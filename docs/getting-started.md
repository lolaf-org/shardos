# Getting started

A shardos node runs beside a primos node. Primos decides which node leads; shardos uses that leader to decide which
node owns which shard, and tells every node its own.

```java
List<Peer> peers = Arrays.asList(
        Peer.application(2, "node-b", 7420),
        Peer.application(3, "node-c", 7420));

PrimosNode primos = PrimosNode.builder()
        .clusterConfig(ClusterConfig.builder()
                .applicationName("orders")
                .nodeId(1)
                .peers(peers)
                .build())
        .clusterSecret(secret)
        .store(() -> new FileStateStore(Paths.get("/var/lib/orders/primos")))
        .transport(UdpTransport.builder()
                .bindAddress(new InetSocketAddress(7420))
                .peers(peers))
        .build();

Shardos shardos = Shardos.create(ShardosSettings.builder()
        .coordinator(PrimosCoordinator.on(primos))       // who is in the cluster, and who leads
        .transport(JdkHttpTransport.builder().build())   // how nodes reach each other: HTTP on port 7421
        .shardCount(ShardCount.of(256))                  // fixed for the life of the cluster
        .secret(secret)
        .listener(orders::onShardsChanged)
        .build());

shardos.start();
primos.start();
```

Start shardos first, so that it is listening when primos reports its first leader. The cluster's members are primos'
application peers; a primos witness never owns a shard.

## Settings

`ShardosSettings` is an immutable value built once; `Shardos.create(...)` checks it and throws on a value out of
range.

| setting | default | what it is |
|---------|---------|------------|
| `coordinator` | required | the leader election, `PrimosCoordinator.on(primos)` |
| `transport` | required | how nodes talk, `JdkHttpTransport` |
| `shardCount` | required | how many shards, 1 to 65,536; see [Placement](placement.md) |
| `secret` | required, unless `unauthenticated(true)` | the key every node signs with; add several to rotate |
| `listener` | does nothing | told of every change to this node's shards |
| `placement` | `Placement.spread()` | how shards are spread; see [Placement](placement.md) |
| `weight`, `zone` | `1`, `"default"` | this node's share and where it runs |
| `handover` | `FENCED` | how a shard moves; see [Handover](handover.md) |
| `leaseDuration`, `leaseDrift` | 10s, 1% | the lease, with `ACKNOWLEDGED` only |
| `releaseConfirmation` | `AUTOMATIC` | who says a released shard is drained, with `ACKNOWLEDGED` only |
| `silenceGrace` | 30s | how long a silent node keeps its shards before they move |

Every node of a cluster must use the same shard count, handover and secret.

## Who owns a key

```java
Optional<Ownership> ownership = shardos.ownership(orderId);
if (ownership.map(Ownership::isMine).orElse(false)) {
    process(order, ownership.get().epoch());
}
```

`ownership(key)` reads the owner, whether it is this node, and the epoch from the same assignment. Carry that epoch
with the work: it is what lets a backend refuse a node that has lost the shard since. It is empty until the first
assignment arrives.

The other questions are shortcuts over the same assignment:

- `owns(key)` is `isMine()` alone, for a check with no side effect.
- `owner(key)` says which node to forward a request to.
- `ownedShards()` lists every shard this node may act on now.
- `epoch()` and `assignment()` give the assignment in force, for logging or for routing by hand.

A key is hashed the same way on every node. For a binary key, `shardCount.shardOf(bytes)` gives its shard, and
`ownership(shard)` answers for it.

## Hearing when shards move

The listener is called each time this node applies a new assignment, with the shards it gained and lost:

```java
ShardsListener listener = (acquired, released, epoch) -> {
    for (int shard : released) {
        workers.stop(shard);
    }
    for (int shard : acquired) {
        workers.start(shard, epoch);
    }
};
```

It runs on shardos' own thread, so it must return quickly: hand anything slow to your own executor. When the shard
must be drained before anyone else takes it, use the `ACKNOWLEDGED` handover with
`releaseConfirmation(ReleaseConfirmation.BY_APPLICATION)`, and call `shardos.released(shard)` once the drain is done;
[Handover](handover.md) explains what that buys.

## The transport

`JdkHttpTransport` is the JDK's own HTTP server and client, with no dependency: every node listens on one port, 7421 by
default, and is reached on the host primos knows it by.

```java
JdkHttpTransport transport = JdkHttpTransport.builder()
        .port(7421)
        .port(3, 7431)                 // node 3 shares a host with another node
        .bindHost("10.0.0.1")
        .build();
```

TLS is not needed for safety: every body is signed and checked by shardos. Put TLS in front only if the assignment
itself must stay private.

## Secrets

Every message between nodes carries an HMAC-SHA256 tag made with the shared secret, checked before anything is read. To
rotate, list the new secret first and the old one second, roll every node, then drop the old one:

```java
ShardosSettings.builder()
        .secret(newSecret)
        .secret(oldSecret)
```

The first secret signs and any of them verifies. Without a secret, `Shardos.create(...)` refuses the settings unless
they say `unauthenticated(true)`: anyone who can reach the port could then decide which shards a node owns.

## Stopping

Close shardos, then primos:

```java
shardos.close();
primos.close();
```

`close()` returns once this node has stopped: it owns nothing from then on, and the listener has been told every shard
it worked on is released. Closing primos then tells the cluster the node left, and the leader moves its shards at once
instead of waiting out its silence grace.
