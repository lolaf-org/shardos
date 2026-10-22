# Shardos examples

Runnable programs, smallest first. Each one runs a whole cluster in a single process on the loopback interface, so
there is nothing to install and nothing to connect to: run it and watch shards move.

Build once from the repository root, then run any example from there:

```bash
./mvnw install -DskipTests
./mvnw -q exec:java -pl shardos-examples -Dexec.mainClass=org.lolaf.shardos.examples.QuickstartExample
```

Node `n` uses UDP port `17420 + n` for primos and TCP port `17520 + n` for shardos. The examples print what they show;
set `org.slf4j.simpleLogger.defaultLogLevel=info` in
[`simplelogger.properties`](src/main/resources/simplelogger.properties) to watch shardos and primos at work beside it.

## `QuickstartExample`: start here

Three nodes share twelve shards. Every node answers who owns a few keys, then node 3 leaves and its shards move to the
other two. [`QuickstartExample`](src/main/java/org/lolaf/shardos/examples/QuickstartExample.java) has the whole of the
wiring in `startNode`, with nothing hidden in a helper: a primos node, which elects the leader, and a shardos node
beside it, which the leader tells what it owns. A clean stop moves the leaving node's shards at once, and nothing
else moves.

```
node 1 under Epoch(term=1, version=1): +[0, 3, 6, 9] -[]
node 2 under Epoch(term=1, version=1): +[1, 4, 7, 10] -[]
node 3 under Epoch(term=1, version=1): +[2, 5, 8, 11] -[]
node 1 owns shards [0, 3, 6, 9]
node 2 owns shards [1, 4, 7, 10]
node 3 owns shards [2, 5, 8, 11]
order-1 is shard  1, owned by node 2 under Epoch(term=1, version=3)
order-2 is shard 11, owned by node 3 under Epoch(term=1, version=3)
order-3 is shard  1, owned by node 2 under Epoch(term=1, version=3)
order-4 is shard  7, owned by node 2 under Epoch(term=1, version=3)
order-5 is shard  5, owned by node 3 under Epoch(term=1, version=3)

node 3 leaves
node 3 under Epoch(term=1, version=3): +[] -[2, 5, 8, 11]
node 2 under Epoch(term=1, version=4): +[5, 11] -[]
node 1 under Epoch(term=1, version=4): +[2, 8] -[]
node 1 owns shards [0, 2, 3, 6, 8, 9]
node 2 owns shards [1, 4, 5, 7, 10, 11]
order-1 is shard  1, owned by node 2 under Epoch(term=1, version=4)
order-2 is shard 11, owned by node 2 under Epoch(term=1, version=4)
order-3 is shard  1, owned by node 2 under Epoch(term=1, version=4)
order-4 is shard  7, owned by node 2 under Epoch(term=1, version=4)
order-5 is shard  5, owned by node 2 under Epoch(term=1, version=4)
```

## `FencedWritesExample`: the default handover

With `FENCED`, a new owner starts at once, so for a moment two nodes may act on one shard. The epoch each carries is
what lets the backend refuse the old one. Here the backend is a map standing in for a database with a fence row per
shard: a node records the epoch in a shard's fence before working on it, and every write is checked against it.

```
node 1 owns order-7 (shard 6) under Epoch(term=1, version=1)
node 1 writes v1: accepted

node 1 drains itself with weight 0
node 2 owns order-7 under Epoch(term=1, version=3) and raised its fence first
node 2 writes v2: accepted
node 1's late write under Epoch(term=1, version=1): refused, a newer owner raised the fence
order-7 is v2
```

## `DrainExample`: never two owners

With `ACKNOWLEDGED` and `ReleaseConfirmation.BY_APPLICATION`, a node drains a shard it releases, on its own executor,
and calls `released(shard)` when done; only then does the leader give the shard to someone else. Every node records the
shards it works on in one shared map, so an overlap would show. Node 3 drains itself with weight 0, then takes its
share back.

```
node 1 works on [0, 3, 6, 9]
node 2 works on [1, 4, 7, 10]
node 3 works on [2, 5, 8, 11]

node 3 drains itself with weight 0
node 1 works on [0, 2, 3, 5, 6, 9]
node 2 works on [1, 4, 7, 8, 10, 11]
node 3 works on []

node 3 takes its share back with weight 1
node 1 works on [0, 2, 3, 5]
node 2 works on [1, 4, 7, 8]
node 3 works on [6, 9, 10, 11]

shards worked on by two nodes at once: 0
```

## `PlacementExample`: what the leader computes

No cluster at all: twelve shards placed over two zones with one standby each, then what moves when a node joins and
when one is drained. Every placement starts from the one in force, so only the shards a change forces move.

```
node 4 joins us-east with weight 2
 shard  prefers   owner        standby
     0  eu-west   1 eu-west    3 us-east
   ...
     8  us-east   4 us-east    1 eu-west
     9  us-east   4 us-east    2 eu-west
    10  us-east   4 us-east    1 eu-west
    11  us-east   4 us-east    2 eu-west
 4 of 12 shards moved: shard 8 from node 3 to node 4, shard 9 from node 3 to node 4, shard 10 from node 3 to node 4, shard 11 from node 3 to node 4
```

[`PlacementExample`](src/main/java/org/lolaf/shardos/examples/PlacementExample.java) prints the full tables, before and
after each change.

## Tested

[`ExamplesTest`](src/test/java/org/lolaf/shardos/examples/ExamplesTest.java) runs every example and checks it shows
what this page says, so an example cannot quietly stop working.
