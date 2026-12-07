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
import java.util.Comparator;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;

import lombok.Value;
import org.lolaf.shardos.api.Epoch;

/**
 * What the leader knows of its followers' leases, during one leadership: when each last renewed, by its own clock;
 * which epoch each said it holds; and which shards each confirmed it released.
 *
 * <p>Written as requests arrive on the transport's threads and read by the shardos thread, so every map is concurrent.
 */
final class Leases {

    private static final Epoch NOTHING_HELD = Epoch.of(0, 0);
    // Far enough back to be expired under any lease, without overflowing when the lease is added.
    private static final long LONG_AGO = Long.MIN_VALUE / 2;

    private final LeaseTerms leaseTerms;
    private final Map<Integer, Long> renewedAt;
    private final Map<Integer, Epoch> heldEpochs;
    private final Map<Integer, Integer> releasedBy;
    private volatile long electedAt;

    Leases(LeaseTerms leaseTerms) {
        this.leaseTerms = leaseTerms;
        this.renewedAt = new ConcurrentHashMap<>();
        this.heldEpochs = new ConcurrentHashMap<>();
        this.releasedBy = new ConcurrentHashMap<>();
    }

    /**
     * A node and the epoch it said it holds.
     */
    @Value
    static class Held {
        int nodeId;
        Epoch epoch;
    }

    /**
     * A new leadership knows nothing of the last one's renewals, so every member's lease is counted from the election:
     * none can be granted away before it would have expired. The exception is a previous leader seen leaving: the
     * successor of a leader that stopped usually hears it leave before it is elected.
     */
    void elected(long now, Collection<Integer> nodeIds, OptionalInt previousLeaderLeft) {
        renewedAt.clear();
        heldEpochs.clear();
        releasedBy.clear();
        electedAt = now;
        nodeIds.forEach(nodeId -> renewedAt.put(nodeId, now));
        previousLeaderLeft.ifPresent(this::departed);
    }

    void renewed(int nodeId, long now, Epoch heldEpoch) {
        renewedAt.put(nodeId, now);
        heldEpochs.put(nodeId, heldEpoch == null ? NOTHING_HELD : heldEpoch);
    }

    /**
     * A node that left on purpose has stopped, so its lease counts as expired at once.
     */
    void departed(int nodeId) {
        renewedAt.put(nodeId, LONG_AGO);
    }

    boolean expired(int nodeId, long now) {
        return now > expiresAt(nodeId);
    }

    long expiresAt(int nodeId) {
        return renewedAt.getOrDefault(nodeId, electedAt) + leaseTerms.driftedNanos();
    }

    /**
     * Whether a node has renewed during this leadership, and so said which epoch it holds.
     */
    boolean reported(int nodeId) {
        return heldEpochs.containsKey(nodeId);
    }

    /**
     * The newest epoch any follower said it holds, with that follower.
     */
    Optional<Held> newestHeld() {
        return heldEpochs.entrySet().stream()
                .filter(entry -> !entry.getValue().equals(NOTHING_HELD))
                .map(entry -> new Held(entry.getKey(), entry.getValue()))
                .max(Comparator.comparing(Held::epoch));
    }

    void recordRelease(int shard, int nodeId) {
        releasedBy.put(shard, nodeId);
    }

    boolean isReleased(int shard, int nodeId) {
        Integer by = releasedBy.get(shard);
        return by != null && by == nodeId;
    }

    void granted(int shard) {
        releasedBy.remove(shard);
    }
}
