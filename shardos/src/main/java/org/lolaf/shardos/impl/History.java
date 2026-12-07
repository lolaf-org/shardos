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

import java.util.Optional;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;

import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;

/**
 * The last assignments a leader published or adopted, so it can tell what a renewing follower holds. Written on the
 * shardos thread, read on the transport's.
 */
final class History {

    private static final int CAPACITY = 64;

    private final ConcurrentNavigableMap<Epoch, Assignment> byEpoch;

    History() {
        this.byEpoch = new ConcurrentSkipListMap<>();
    }

    void remember(Assignment assignment) {
        byEpoch.put(assignment.epoch(), assignment);
        while (byEpoch.size() > CAPACITY) {
            byEpoch.pollFirstEntry();
        }
    }

    Optional<Assignment> get(Epoch epoch) {
        return Optional.ofNullable(byEpoch.get(epoch));
    }
}
