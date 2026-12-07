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

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import lombok.Getter;

/**
 * Which members count as gone. Silence moves nothing until it has lasted the grace period: a paused node looks exactly
 * like a dead one, and moving its shards on every pause would reshuffle them for nothing. A node that flaps restarts
 * the wait.
 */
final class Silences {

    private final Loop loop;
    @Getter
    private final Duration grace;
    private final Set<Integer> gone;
    private final Map<Integer, Long> silenceGeneration;
    private long generation;

    Silences(Loop loop, Duration grace) {
        this.loop = loop;
        this.grace = grace;
        this.gone = ConcurrentHashMap.newKeySet();
        this.silenceGeneration = new HashMap<>();
    }

    /**
     * Callable from any thread.
     */
    boolean isGone(int nodeId) {
        return gone.contains(nodeId);
    }

    /**
     * @param onGone run once the silence has lasted the grace period
     */
    void unreachable(int nodeId, Runnable onGone) {
        if (gone.contains(nodeId)) {
            return;
        }
        long thisSilence = ++generation;
        silenceGeneration.put(nodeId, thisSilence);
        loop.schedule(() -> {
            if (Long.valueOf(thisSilence).equals(silenceGeneration.get(nodeId))) {
                silenceGeneration.remove(nodeId);
                gone.add(nodeId);
                onGone.run();
            }
        }, grace.toMillis());
    }

    /**
     * @return whether the node had been counted gone
     */
    boolean reachable(int nodeId) {
        silenceGeneration.remove(nodeId);
        return gone.remove(nodeId);
    }

    /**
     * @return whether the node was not already counted gone
     */
    boolean departed(int nodeId) {
        silenceGeneration.remove(nodeId);
        return gone.add(nodeId);
    }
}
