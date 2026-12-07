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

import java.util.Arrays;
import java.util.function.IntPredicate;

import lombok.experimental.UtilityClass;
import org.lolaf.shardos.api.Assignment;

/**
 * The next step of an acknowledged handover, from the assignment in force towards the one placement wants.
 *
 * <p>A shard keeps an owner that is its target. A shard leaving its owner is first published as released by it, with no
 * owner. A released shard is granted to its target once its holder confirmed the release, or once the holder's lease
 * has expired; a shard whose owner's lease expired is granted at once, since that owner has already stopped.
 */
@UtilityClass
class HandoverPlan {

    /**
     * Whether a node confirmed it released a shard, during this leadership.
     */
    @FunctionalInterface
    interface ReleaseLedger {
        boolean isReleased(int shard, int nodeId);
    }

    static Assignment.Builder stage(Assignment current, Assignment target, ReleaseLedger ledger, IntPredicate expired) {
        Assignment.Builder staged = Assignment.builder(target.epoch(), target.shardCount());
        current.shardCount().shards().forEach(shard -> {
            int releasing = current.releasing(shard).orElse(Assignment.NOBODY);
            int owner = current.owner(shard).orElse(Assignment.NOBODY);
            int targetOwner = target.owner(shard).orElse(Assignment.NOBODY);
            if (releasing != Assignment.NOBODY) {
                boolean stopped = ledger.isReleased(shard, releasing) || expired.test(releasing);
                place(staged, shard, stopped ? targetOwner : Assignment.NOBODY, stopped ? Assignment.NOBODY : releasing,
                        target.standbys(shard));
            } else if (owner == Assignment.NOBODY || owner == targetOwner || expired.test(owner)) {
                place(staged, shard, targetOwner, Assignment.NOBODY, target.standbys(shard));
            } else {
                place(staged, shard, Assignment.NOBODY, owner, target.standbys(shard));
            }
        });
        return staged;
    }

    private static void place(Assignment.Builder staged, int shard, int grantedTo, int releasedBy, int[] standbys) {
        if (grantedTo != Assignment.NOBODY) {
            staged.owner(shard, grantedTo);
        }
        if (releasedBy != Assignment.NOBODY) {
            staged.releasing(shard, releasedBy);
        }
        staged.standbys(shard, Arrays.stream(standbys).filter(nodeId -> nodeId != grantedTo && nodeId != releasedBy).toArray());
    }
}
