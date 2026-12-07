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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;

/**
 * What must hold after every simulated event, checked against a snapshot of every live node's view so each rule can
 * be proven to fire on a snapshot made by hand.
 */
final class SimInvariants {

    /**
     * One live node's view: which node, which incarnation of it, and what it holds.
     */
    static final class View {
        final int id;
        final int incarnation;
        final Optional<Assignment> held;
        /**
         * The shards the node may act on: assigned to it and, with an acknowledged handover, under a live lease.
         */
        final int[] acting;

        View(int id, int incarnation, Optional<Assignment> held, int[] acting) {
            this.id = id;
            this.incarnation = incarnation;
            this.held = held;
            this.acting = acting;
        }
    }

    private final boolean exclusiveOwnership;
    private final Map<Epoch, Assignment> seen;
    private final Map<String, Epoch> latest;

    /**
     * @param exclusiveOwnership whether no shard may have two owners at any instant: true for an acknowledged handover,
     *                           false for a fenced one, which lets two nodes overlap until the slower one applies
     */
    SimInvariants(boolean exclusiveOwnership) {
        this.exclusiveOwnership = exclusiveOwnership;
        this.seen = new HashMap<>();
        this.latest = new HashMap<>();
    }

    void check(List<View> views) {
        for (View view : views) {
            if (view.held.isEmpty()) {
                continue;
            }
            Assignment held = view.held.get();
            Assignment before = seen.putIfAbsent(held.epoch(), held);
            if (before != null && !before.equals(held)) {
                throw new AssertionError("two different assignments under " + held.epoch()
                        + ": node " + view.id + " holds one, another node the other");
            }
            String instance = view.id + "#" + view.incarnation;
            Epoch previous = latest.put(instance, held.epoch());
            if (previous != null && previous.isAfter(held.epoch())) {
                throw new AssertionError("node " + view.id + " went back from " + previous + " to " + held.epoch());
            }
        }
        if (exclusiveOwnership) {
            Map<Integer, Integer> ownerOf = new HashMap<>();
            for (View view : views) {
                for (int shard : view.acting) {
                    Integer other = ownerOf.putIfAbsent(shard, view.id);
                    if (other != null) {
                        throw new AssertionError("shard " + shard + " is acted on by node " + other + " and node "
                                + view.id + " at once");
                    }
                }
            }
        }
    }
}
