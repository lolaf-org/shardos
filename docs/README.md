# Shardos documentation

Start with [Getting started](getting-started.md), then read [Handover](handover.md) before your application acts on a
shard.

To see it run first, the [examples](../shardos-examples/README.md) each start a whole cluster in one process.

| guide | what it answers |
|-------|-----------------|
| [Getting started](getting-started.md) | How do I start a node, ask who owns a key, hear when my shards change, and stop cleanly? |
| [Handover](handover.md) | How does a shard move between nodes, what do `FENCED` and `ACKNOWLEDGED` guarantee, and how do I choose the lease length? |
| [Placement](placement.md) | How many shards do I need, how are they spread, and how do weights, zones, standbys and draining work? |
| [Wire protocol](protocol.md) | What do nodes say to each other, how is it signed, and what is in an assignment's bytes? |

The examples in these pages are compiled and run as a test
([`ReadmeExamplesTest`](../shardos-primos/src/test/java/org/lolaf/shardos/primos/ReadmeExamplesTest.java)), so an API
change that makes them wrong breaks the build.
