# Handover: how a shard moves between nodes

When an assignment changes, a shard can move from one node to another: a node joined, left, crashed, or the leader
rebalanced. Shardos offers two ways to make that move, chosen with `handover(...)` in the settings. Every node of a
cluster must use the same one; a node configured differently refuses the leader's assignment and logs an error naming
both.

| | `FENCED` (default) | `ACKNOWLEDGED` |
|---|---|---|
| two nodes acting on one shard | possible, briefly | never, except the one case under *What a lease cannot do* |
| what the backend must do | refuse an epoch lower than the highest it has seen for that shard | nothing |
| gap while a shard moves | none | until the old owner confirms, or its lease runs out |
| reply needed from the old owner | no | yes, or its lease expiring |

Choose `FENCED` when the system your work touches can check an epoch atomically (a conditional update, a
compare-and-set). Choose `ACKNOWLEDGED` when it cannot: a message broker, a file, an external API.

## `FENCED`

Each node applies a new assignment as soon as it fetches it. For the moment between the new owner applying it and the
old owner applying it, both may act on the shard. Safety comes from the epoch:

- Read ownership with `ownership(key)`, which gives the owner and the epoch from one assignment, and carry that epoch
  with every action on the shard.
- **Before working on a shard it just acquired, the new owner records its epoch in the shard's fence record.** From
  then on the backend refuses anything carrying a lower epoch for that shard, so the old owner's late work fails.
  Without this first write the old owner can still write before the new owner's first one raises the fence.
- An epoch is the pair `(term, version)`, compared term first. In SQL, a row comparison does it:
  `UPDATE shard_fence SET term = ?, version = ? WHERE shard = ? AND (term, version) < (?, ?)`.

## `ACKNOWLEDGED`

A shard moves in two steps:

1. The leader publishes the shard as **released** by its owner, with no owner. The owner stops working on it: its
   listener reports the shard released.
2. Once the old owner has confirmed it stopped, or its lease has run out, the leader publishes the shard as **owned**
   by the new owner.

Between the two steps the shard has no owner. That gap is the price of never having two.

**Confirming a release** is automatic by default: shardos confirms as soon as your listener returns. If your
application needs to drain first, set `releaseConfirmation(BY_APPLICATION)` and call `released(shard)` when it is done.
Until then the shard stays unowned, so a node that never confirms keeps it unowned until that node's lease lapses or
it is declared gone.

### Leases

Every owner holds a lease covering all its shards, and may act on them only while it is valid: in this mode
`ownership(...).isMine()` is true only for an assigned shard **and** a live lease.

- Each node renews with the leader every third of the lease length, `L`. Its lease runs from the moment it *sent* its
  last answered renewal, plus `L`. The leader records when it *received* each renewal, and counts that node's lease as
  expired `L × (1 + drift)` later. Each side measures only intervals on its own monotonic clock, so no clock
  synchronisation is needed, and a late renewal gives a shorter lease, never a longer one.
- A node whose lease runs out stops its shards on its own and reports them released. This is what makes a crashed,
  paused or partitioned owner safe to replace: by the time the leader may grant its shards, it has stopped.
- The leader revokes a node by refusing its renewals, which it does for a node it considers gone.
- A follower's lease never outlasts its leader's: each answer says how long ago the leader's own leadership was last
  confirmed, and the follower's lease is that much shorter. A leader deposed without knowing it, still answering a
  follower cut off with it, can therefore keep nobody working past the moment its successor may move their shards.
- The leader cannot renew its own lease, so it uses the election's own evidence: its lease runs from the moment a
  quorum last confirmed its leadership (`leadershipConfirmedNanos()` in primos) plus `L`. A leader frozen and replaced
  finds its lease expired when it wakes.
- `L` is the leader's, carried in every assignment, so no node can use a longer lease than the leader waits out.

### A leader change

A new leader may hold an older assignment than some of its followers, because a leader often publishes moments before
it fails. Planning from that older assignment could hand a shard back to a node that already released it, while the new
owner still works on it. So a new leader does not plan until it knows the latest assignment anyone may be acting on:

- Every renewal carries the epoch the node holds. A renewal naming an epoch newer than the new leader's own makes it
  fetch that assignment from the node that holds it, and plan from the newest.
- It plans once every member has renewed with it, or has run out its lease, `L × (1 + drift)` after the election.

**Nobody stops while it catches up.** Until it plans, the new leader vouches for no shard, but it lets every lease that
has not lapsed continue over the shards it already covered, its own included; a lapsed lease is not revived. A leader
change therefore never interrupts work, whether the old leader stopped or crashed.

In a healthy cluster every member renews within a round trip of the election, so the new leader plans almost at once.
A member silent at that moment, such as a crashed old leader, delays planning by `L`, and it must: that member might
still be acting. That delays moving shards, not working on them.

A renewal extends a lease only for the epoch the node holds, and only while the leader confirms that node's shards in
it are still its own. Otherwise the leader answers that the node is stale, the lease is not extended, and the node
fetches. A node whose shards did not move keeps renewing on its older epoch without a gap; a stale claim is never
revived.

### Stopping a node

Close shardos before the coordinator, and let the process exit normally. `close()` returns only once the node has
stopped: from then on it owns nothing, and your listener has been told every shard it worked on is released. Stopping
primos afterwards tells the cluster the node left, and the leader then moves its shards at once rather than waiting
out its lease, which is safe only because the node has already stopped. A leader that stops this way has its shards
moved within a round trip of its successor's election.

### Choosing `L` and the silence grace

`leaseDuration(...)`, 10s by default, set on every node and used as the leader's. Safety does not depend on its
length; availability does.

- **It must comfortably exceed your worst pause plus a renewal round trip.** A node paused for longer than its lease
  has left loses its shards: safe, but the leader moves them.
- **It does not speed up crash recovery below the silence grace.** A crashed owner's shards move only once its silence
  has lasted `silenceGrace(...)` (30s by default) and its lease has expired. A clean stop or a rebalance is confirmed,
  so it moves at once whatever `L` is.
- **What `L` bounds** is a new leader waiting for a member that is silent at the election, and a partitioned owner
  being revoked.

Starting points: 2 to 3s on a LAN with small heaps or a pauseless collector (ZGC, Shenandoah); three times your worst
measured pause otherwise, which is why the default is a conservative 10s.

The drift margin, `leaseDrift(...)`, 1% by default, covers the two clocks running at slightly different rates; it is
not a correction for clocks that disagree on the time, which shardos never compares.

### What a lease cannot do

**A lease cannot stop an action already past its check.** A node that checks its lease, starts a write and freezes in
the middle of it for longer than the lease it had left can complete the write after the shard has moved. No lease
scheme closes that gap, because the check and the effect are not one atomic step; only a backend that refuses a stale
epoch does, which is `FENCED`.

So `ACKNOWLEDGED` is fully safe for clean handovers, and safe for crashes and pauses unless an owner freezes mid-action
for longer than its remaining lease. `leaseRemaining()` lets you avoid starting a long action close to expiry.

### Assumptions

- A heartbeat reply in the election is never delayed by more than the election's minimum timeout (300ms on primos'
  LAN profile). The leader's own lease relies on it.
- Clocks may drift by up to the configured margin over one lease length.
