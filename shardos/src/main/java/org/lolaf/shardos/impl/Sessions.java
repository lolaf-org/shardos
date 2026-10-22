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
import java.util.Map;
import java.util.Random;

/**
 * The leader's current session with each follower, which is what makes a recorded request worthless.
 *
 * <p>A HELLO opens a fresh session and replaces the node's previous one; every other request must name the current
 * session and a sequence above the last one accepted. Synchronized because a transport answers on its own threads.
 */
final class Sessions {

    private final Random random;
    private final Map<Integer, long[]> current = new HashMap<>();

    /**
     * @param random only has to make a new session differ from the old ones, since every request is signed anyway;
     *               seeded in the simulation so a run repeats exactly
     */
    Sessions(Random random) {
        this.random = random;
    }

    synchronized long open(int node) {
        long session;
        do {
            session = random.nextLong();
        } while (session == 0);
        current.put(node, new long[] {session, 0});
        return session;
    }

    /**
     * Whether a request on this session and sequence is fresh, recording it if so.
     */
    synchronized boolean accept(int node, long session, long sequence) {
        long[] state = current.get(node);
        if (state == null || state[0] != session || sequence <= state[1]) {
            return false;
        }
        state[1] = sequence;
        return true;
    }

    /**
     * Forgets every session, as a node that stops leading must: the next leader issues its own.
     */
    synchronized void clear() {
        current.clear();
    }
}
