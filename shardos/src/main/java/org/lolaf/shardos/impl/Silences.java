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
import lombok.RequiredArgsConstructor;

/**
 * Which members count as gone. Silence moves nothing until it has lasted the grace period: a paused node looks exactly
 * like a dead one, and moving its shards on every pause would reshuffle them for nothing. A node that flaps restarts
 * the wait.
 */
@RequiredArgsConstructor
final class Silences {

    private final Loop loop;
    @Getter
    private final Duration grace;
    private final Set<Integer> gone = ConcurrentHashMap.newKeySet();
    private final Map<Integer, Long> silentSince = new HashMap<>();
    private long silences;

    /**
     * Callable from any thread.
     */
    boolean isGone(int node) {
        return gone.contains(node);
    }

    /**
     * @param onGone run once the silence has lasted the grace period
     */
    void unreachable(int node, Runnable onGone) {
        if (gone.contains(node)) {
            return;
        }
        long silence = ++silences;
        silentSince.put(node, silence);
        loop.schedule(() -> {
            if (Long.valueOf(silence).equals(silentSince.get(node))) {
                silentSince.remove(node);
                gone.add(node);
                onGone.run();
            }
        }, grace.toMillis());
    }

    /**
     * @return whether the node had been counted gone
     */
    boolean reachable(int node) {
        silentSince.remove(node);
        return gone.remove(node);
    }

    /**
     * @return whether the node was not already counted gone
     */
    boolean departed(int node) {
        silentSince.remove(node);
        return gone.add(node);
    }
}
