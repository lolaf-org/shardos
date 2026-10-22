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

import java.util.HashMap;
import java.util.Map;

import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Ownership;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;

/**
 * The {@code FENCED} handover, the default: a new owner starts at once, so for a moment two nodes may act on a shard,
 * and the epoch each carries is what lets the backend refuse the old one.
 *
 * <p>Two nodes share twelve shards. The owner of {@code order-7} writes it, then drains itself with weight 0, and its
 * write arriving late, after the shard moved, is refused.
 */
public final class FencedWritesExample {

    private static final ShardCount SHARDS = ShardCount.of(12);
    private static final String KEY = "order-7";

    private FencedWritesExample() {
    }

    public static void main(String[] args) {
        FencedStore store = new FencedStore();
        try (LocalCluster cluster = new LocalCluster("fenced-writes", 2)) {
            for (int id = 1; id <= 2; id++) {
                cluster.add(id, ShardosSettings.builder()
                        .shardCount(SHARDS)
                        .listener((acquired, released, epoch) -> {
                            for (int shard : acquired) {
                                store.raiseFence(shard, epoch);
                            }
                        }));
            }
            cluster.start();

            int shard = SHARDS.shardOf(KEY);
            LocalCluster.await("one node owns " + KEY, () -> cluster.node(1).owns(KEY) || cluster.node(2).owns(KEY));
            int oldOwner = cluster.node(1).owns(KEY) ? 1 : 2;
            int newOwner = 3 - oldOwner;
            Ownership before = cluster.node(oldOwner).ownership(KEY).orElseThrow();
            System.out.printf("node %d owns %s (shard %d) under %s%n", oldOwner, KEY, shard, before.epoch());
            System.out.printf("node %d writes v1: %s%n", oldOwner, outcome(store.write(shard, before.epoch(), KEY, "v1")));

            System.out.printf("%nnode %d drains itself with weight 0%n", oldOwner);
            cluster.node(oldOwner).declare(0, Member.DEFAULT_ZONE);
            Shardos taker = cluster.node(newOwner);
            LocalCluster.await("node " + newOwner + " raises the fence of shard " + shard,
                    () -> taker.owns(KEY) && store.fence(shard).isAfter(before.epoch()));
            Ownership after = taker.ownership(KEY).orElseThrow();
            System.out.printf("node %d owns %s under %s and raised its fence first%n", newOwner, KEY, after.epoch());
            System.out.printf("node %d writes v2: %s%n", newOwner, outcome(store.write(shard, after.epoch(), KEY, "v2")));

            System.out.printf("node %d's late write under %s: %s%n", oldOwner, before.epoch(),
                    outcome(store.write(shard, before.epoch(), KEY, "late v1")));
            System.out.printf("%s is %s%n", KEY, store.read(KEY));
        }
    }

    private static String outcome(boolean accepted) {
        return accepted ? "accepted" : "refused, a newer owner raised the fence";
    }

    /**
     * Stands in for a database with a fence row per shard. In SQL the fence is raised with
     * {@code UPDATE shard_fence SET term = ?, version = ? WHERE shard = ? AND (term, version) < (?, ?)}, and every write
     * checks it in the same transaction.
     */
    static final class FencedStore {

        private static final Epoch NONE = Epoch.of(0, 0);

        private final Map<Integer, Epoch> fences = new HashMap<>();
        private final Map<String, String> rows = new HashMap<>();

        synchronized void raiseFence(int shard, Epoch epoch) {
            fences.merge(shard, epoch, (raised, proposed) -> proposed.isAfter(raised) ? proposed : raised);
        }

        synchronized Epoch fence(int shard) {
            return fences.getOrDefault(shard, NONE);
        }

        synchronized boolean write(int shard, Epoch epoch, String key, String value) {
            if (fence(shard).isAfter(epoch)) {
                return false;
            }
            rows.put(key, value);
            return true;
        }

        synchronized String read(String key) {
            return rows.get(key);
        }
    }
}
