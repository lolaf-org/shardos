/*
 * Copyright © 2026 Lolaf.org
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lolaf.shardos.examples;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.ReleaseConfirmation;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardsListener;
import org.lolaf.shardos.api.ShardosSettings;

/**
 * The {@code ACKNOWLEDGED} handover with the application confirming releases: a shard is drained before anyone else
 * takes it, so no two nodes ever work on one shard, even for a moment.
 *
 * <p>Three nodes share twelve shards, and every node records which shards it works on in one shared map, so an
 * overlap would show. Node 3 drains itself with weight 0, every shard it held moving only once it has finished with
 * it, and then takes its share back.
 */
public final class DrainExample {

    private static final ShardCount SHARDS = ShardCount.of(12);
    private static final int NODES = 3;
    private static final long DRAIN_MILLIS = 300;

    private DrainExample() {
    }

    public static void main(String[] args) {
        Map<Integer, Integer> workingOn = new ConcurrentHashMap<>();
        AtomicInteger overlaps = new AtomicInteger();
        AtomicBoolean watching = new AtomicBoolean(true);
        ExecutorService drains = Executors.newCachedThreadPool();
        try (LocalCluster cluster = new LocalCluster("drain", NODES)) {
            for (int id = 1; id <= NODES; id++) {
                Worker worker = new Worker(id, workingOn, overlaps, watching, drains);
                worker.shardos = cluster.add(id, ShardosSettings.builder()
                        .shardCount(SHARDS)
                        .handover(Handover.ACKNOWLEDGED)
                        .leaseDuration(Duration.ofSeconds(2))
                        .releaseConfirmation(ReleaseConfirmation.BY_APPLICATION)
                        .listener(worker));
            }
            cluster.start();
            awaitShares("every shard is worked on", workingOn, 4, 4, 4);
            print(workingOn);

            System.out.println("\nnode 3 drains itself with weight 0");
            cluster.node(3).declare(0, Member.DEFAULT_ZONE);
            awaitShares("node 3 has handed every shard over", workingOn, 6, 6, 0);
            print(workingOn);

            System.out.println("\nnode 3 takes its share back with weight 1");
            cluster.node(3).declare(1, Member.DEFAULT_ZONE);
            awaitShares("node 3 works on its share again", workingOn, 4, 4, 4);
            print(workingOn);

            System.out.printf("%nshards worked on by two nodes at once: %d%n", overlaps.get());
            // Closing hands a node's shards over at once, while this example's drains run on: stop watching first.
            watching.set(false);
            workingOn.clear();
        } finally {
            drains.shutdownNow();
        }
    }

    private static void awaitShares(String what, Map<Integer, Integer> workingOn, int... shares) {
        LocalCluster.await(what, () -> {
            Map<Integer, Long> perNode = workingOn.values().stream()
                    .collect(Collectors.groupingBy(node -> node, Collectors.counting()));
            for (int node = 1; node <= shares.length; node++) {
                if (perNode.getOrDefault(node, 0L) != shares[node - 1]) {
                    return false;
                }
            }
            return true;
        });
    }

    private static void print(Map<Integer, Integer> workingOn) {
        for (int node = 1; node <= NODES; node++) {
            int id = node;
            System.out.printf("node %d works on %s%n", id, workingOn.entrySet().stream()
                    .filter(entry -> entry.getValue() == id).map(Map.Entry::getKey).sorted()
                    .collect(Collectors.toList()));
        }
    }

    /**
     * Starts work on a shard it acquires, and drains one it releases on its own executor, confirming only once
     * done: the listener runs on shardos' thread and must return at once.
     */
    private static final class Worker implements ShardsListener {

        private final int id;
        private final Map<Integer, Integer> workingOn;
        private final AtomicInteger overlaps;
        private final AtomicBoolean watching;
        private final ExecutorService drains;
        private volatile Shardos shardos;

        Worker(int id, Map<Integer, Integer> workingOn, AtomicInteger overlaps, AtomicBoolean watching,
               ExecutorService drains) {
            this.id = id;
            this.workingOn = workingOn;
            this.overlaps = overlaps;
            this.watching = watching;
            this.drains = drains;
        }

        @Override
        public void onShardsChanged(int[] acquired, int[] released, Epoch epoch) {
            if (!watching.get()) {
                return;
            }
            for (int shard : acquired) {
                Integer other = workingOn.putIfAbsent(shard, id);
                if (other != null) {
                    overlaps.incrementAndGet();
                    System.out.printf("node %d acquired shard %d while node %d still works on it%n", id, shard, other);
                }
            }
            for (int shard : released) {
                drains.execute(() -> drain(shard));
            }
        }

        private void drain(int shard) {
            try {
                Thread.sleep(DRAIN_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            workingOn.remove(shard, id);
            shardos.released(shard);
        }
    }
}
