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

import java.util.HashSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;

/**
 * The shards this node confirmed it stopped working on, in an acknowledged handover, and which of those confirmations
 * the leader has yet to hear. The shardos thread only.
 */
final class Releases {

    private final int selfId;
    private final Set<Integer> confirmed;
    private final Set<Integer> unsent;
    private Epoch queuedFor;

    Releases(int selfId) {
        this.selfId = selfId;
        this.confirmed = new HashSet<>();
        this.unsent = new TreeSet<>();
    }

    /**
     * Forgets the shards the assignment no longer has this node releasing. On a new epoch, sends every confirmation
     * again: the leader forgets a release once it grants the shard, and a node that skipped a version granting it back
     * and releasing it again cannot tell, so a confirmation stays true until it sees the grant.
     */
    void track(Assignment assignment) {
        Predicate<Integer> noLongerReleasing = shard -> !assignment.isBeingReleasedBy(shard, selfId);
        confirmed.removeIf(noLongerReleasing);
        unsent.removeIf(noLongerReleasing);
        if (!assignment.epoch().equals(queuedFor)) {
            queuedFor = assignment.epoch();
            unsent.addAll(confirmed);
        }
    }

    /**
     * @return false when the shard was already confirmed
     */
    boolean confirm(int shard) {
        return confirmed.add(shard);
    }

    Set<Integer> confirmed() {
        return confirmed;
    }

    void queue(int shard) {
        unsent.add(shard);
    }

    /**
     * A confirmation belongs to the leadership that received it; the next one must hear it again, or a shard it
     * inherits as released waits for a confirmation already given.
     */
    void requeueAll() {
        unsent.addAll(confirmed);
    }

    void forgetUnsent() {
        unsent.clear();
    }

    boolean hasUnsent() {
        return !unsent.isEmpty();
    }

    int[] unsent() {
        return unsent.stream().mapToInt(Integer::intValue).toArray();
    }

    void delivered(int[] shards) {
        for (int shard : shards) {
            unsent.remove(shard);
        }
    }
}
