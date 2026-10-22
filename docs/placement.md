# Placement: how shards are spread

The leader decides which node owns each shard, and which nodes stand by for it, with a `Placement`. It runs again
whenever a node joins, leaves, or declares a new weight or zone, and it starts from the assignment in force so that it
moves as few shards as it can.

```java
ShardosSettings.builder()
        .shardCount(ShardCount.of(1024))
        .placement(Placement.affinity(shard -> shard < 512 ? "eu-west" : "us-east").withStandbys(1))
        .weight(2)
        .zone("eu-west")
```

## Choosing the shard count

A key belongs to shard `murmur3(key) mod count`, so **the count is fixed for the life of a cluster**: changing it would
send almost every key to a different shard. Work moves between nodes as whole shards, never by rehashing keys.

Pick a count well above the most nodes you will ever run. Shares are whole shards, so with 256 shards over 10 nodes
each owns 25 or 26, but with 16 shards some own one and some two, which is twice the work. Ten to a hundred times the
largest cluster you expect is a good range.

The count is bounded by what the leader serves on each change: about 5 bytes per shard, plus 2 per standby. 65,536 is
the most shardos accepts.

## Spread, the default

`Placement.spread()` shares the shards in proportion to each node's weight:

- Every node's share is fixed first, its quota, and the quotas add up to the shard count.
- Each node keeps the shards it already owned, up to its quota, starting from its lowest; every other shard goes to
  the node furthest below its quota.
- So a change moves only the shards a quota forces off a node. A node joining a cluster of three takes a quarter of the
  shards, all from the others, and nothing else moves.

A placement must be deterministic, and this one is: the order the members are listed in never matters, so a new leader
computing from the same members reaches the same answer instead of reshuffling.

## Weights

A node's weight sets its share, 1 by default, up to 65,535. A node with weight 2 owns twice as many shards as one with
weight 1.

Set it in the settings, or change it at runtime: the leader then replans.

```java
shardos.declare(2, "eu-west");
```

**Weight 0 drains a node.** It owns nothing and stands by for nothing, but stays in the cluster, so you can empty a node
before maintenance without restarting it, and give it its share back with a positive weight. With the `ACKNOWLEDGED`
handover the drain goes through the usual release, so no shard is ever worked on twice.

## Zones

A zone is any string, `"default"` unless set; shardos only compares zones for equality, so it can be a rack, a data
centre or a cloud region.

`Placement.affinity(shard -> zone)` gives each shard a preferred zone. A shard goes to a node of that zone, shared by
weight within the zone. A shard without a preference, or whose zone has no node, is spread over everyone, and a zone
that loses its last node has its shards spread over the survivors rather than piled onto one.

## Standbys

`.withStandbys(n)`, on top of either placement, adds up to `n` standbys per shard, at most 15:

- A standby is always another node than the owner, in another zone than the owner and the earlier standbys whenever
  the nodes allow.
- Standing by is shared evenly, and a standby keeps its place while it stays valid, so standbys move as little as
  owners do.

Read them with `assignment.standbys(shard)`, in the order they would take over. **A standby is a role, not a copy**:
shardos says which nodes should keep a shard warm, and copying the data to them is your application's job. When a
shard's owner goes, the new owner is chosen by the placement's own rules.

## Writing your own

Implement `Placement` to decide yourself. It receives the epoch, the shard count, the members with their weights and
zones, and the assignment in force, and returns the new one built with `Assignment.builder(epoch, shardCount)`. It must
be deterministic, and should start from the assignment in force: every shard it moves is a shard some node stops
working on.
