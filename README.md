# Shardos

[![build](https://github.com/lolaf-org/shardos/actions/workflows/build.yml/badge.svg)](https://github.com/lolaf-org/shardos/actions/workflows/build.yml)
[![Quality gate status](https://sonarcloud.io/api/project_badges/measure?project=lolaf-org_shardos&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=lolaf-org_shardos)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE.txt)

**Sharding for clustered Java applications.** A fixed set of shards is spread over the nodes of a cluster by its
elected leader, and every node is told which shards it owns.

Shardos is an ordinary library for Java 11 and up. It runs inside your process, is coordinated by a leader election
behind an SPI, with [primos](https://github.com/lolaf-org/primos) as the implementation that ships, and depends on
nothing but primos and `slf4j-api`.

## What you get

- **Every key has one owner**: a key maps to one of a fixed number of shards, and the leader gives each shard to one
  node. Any node can answer "who owns this key?" locally, without a round trip.
- **Two ways to move a shard**: `FENCED`, where a new owner starts at once and an epoch lets your backend refuse the
  old one, or `ACKNOWLEDGED`, where the old owner stops first, under a lease, so two nodes never act on one shard.
- **Placement that moves little**: shares follow each node's weight, a change moves only the shards it forces, shards
  can prefer a zone, and standbys land in other zones than their owner.
- **Draining without a restart**: a node that declares weight 0 hands its shards over and stays in the cluster.
- **No leader change stops the work**: a new leader catches up before it plans, and leases run on meanwhile.
- **Authenticated by default**: every message is signed with a shared secret, so plain HTTP is safe against a forged
  assignment.

## What it is not

**An assignment, not a data store.** Shardos says which node owns which shard; it does not move, copy or replicate
your data. The shard count is fixed for the life of a cluster: work moves as whole shards, keys are never rehashed.

## Getting started

```xml
<dependency>
    <groupId>org.lolaf.shardos</groupId>
    <artifactId>shardos-primos</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Build a primos node as its own README shows, then hand it to shardos:

```java
Shardos shardos = Shardos.create(ShardosSettings.builder()
        .coordinator(PrimosCoordinator.on(primos))
        .transport(JdkHttpTransport.builder().build())
        .shardCount(ShardCount.of(256))
        .secret(secret)
        .listener((acquired, released, epoch) ->
                log.info("{} shards acquired, {} released, under {}", acquired.length, released.length, epoch))
        .build());

shardos.start();
primos.start();

Optional<Ownership> ownership = shardos.ownership(orderId);
if (ownership.map(Ownership::isMine).orElse(false)) {
    process(order, ownership.get().epoch());
}
```

Before acting on a shard, read [Handover](docs/handover.md): which mode you pick decides what your backend must do with
that epoch.

## Examples

[`shardos-examples`](shardos-examples/README.md) runs a whole cluster in one process: a quickstart, fenced writes, a
drain with no overlap, and placement over zones.

## Documentation

Everything else is in the [documentation](docs/README.md).

## Status

In development: not yet on Maven Central, and the API may still change. Until the first release, `./mvnw install` from
a clone provides `0.1.0-SNAPSHOT`.

## Licence

Apache License 2.0.
