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
package org.lolaf.shardos.impl;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;

import org.lolaf.shardos.api.Epoch;

/**
 * What the leader knows of its followers' leases, during one leadership: when each last renewed, by its own clock;
 * which epoch each said it holds; and which shards each confirmed it released.
 *
 * <p>Written as requests arrive on the transport's threads and read by the shardos thread, so every map is concurrent.
 */
final class Leases {

    private static final Epoch NOTHING_HELD = Epoch.of(0, 0);

    private final long leaseNanos;
    private final double drift;
    private final Map<Integer, Long> renewedAt = new ConcurrentHashMap<>();
    private final Map<Integer, Epoch> held = new ConcurrentHashMap<>();
    private final Map<Integer, Integer> released = new ConcurrentHashMap<>();
    private volatile long electedAt;

    Leases(long leaseMillis, double drift) {
        this.leaseNanos = leaseMillis * 1_000_000;
        this.drift = drift;
    }

    /**
     * A new leadership knows nothing of the last one's renewals, so every member's lease is counted from the election:
     * none can be granted away before it would have expired. The exception is a previous leader seen leaving: the
     * successor of a leader that stopped usually hears it leave before it is elected.
     */
    void elected(long now, Collection<Integer> members, OptionalInt previousLeaderLeft) {
        renewedAt.clear();
        held.clear();
        released.clear();
        electedAt = now;
        for (int member : members) {
            renewedAt.put(member, now);
        }
        previousLeaderLeft.ifPresent(this::departed);
    }

    void renewed(int node, long now, Epoch heldEpoch) {
        renewedAt.put(node, now);
        held.put(node, heldEpoch == null ? NOTHING_HELD : heldEpoch);
    }

    /**
     * A node that left on purpose has stopped, so its lease counts as expired at once.
     */
    void departed(int node) {
        renewedAt.put(node, Long.MIN_VALUE / 2);
    }

    boolean expired(int node, long now) {
        return now > expiresAt(node);
    }

    long expiresAt(int node) {
        long last = renewedAt.getOrDefault(node, electedAt);
        return last + (long) (leaseNanos * (1 + drift));
    }

    /**
     * Whether a node has renewed during this leadership, and so said which epoch it holds.
     */
    boolean reported(int node) {
        return held.containsKey(node);
    }

    /**
     * The newest epoch any follower said it holds, with that follower.
     */
    Optional<Map.Entry<Integer, Epoch>> newestHeld() {
        return held.entrySet().stream()
                .filter(entry -> !entry.getValue().equals(NOTHING_HELD))
                .max(Map.Entry.comparingByValue());
    }

    void released(int shard, int node) {
        released.put(shard, node);
    }

    boolean isReleased(int shard, int node) {
        Integer by = released.get(shard);
        return by != null && by == node;
    }

    void granted(int shard) {
        released.remove(shard);
    }
}
