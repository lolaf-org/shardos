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
    interface Releases {
        boolean released(int shard, int node);
    }

    static Assignment.Builder stage(Assignment base, Assignment target, Releases releases, IntPredicate expired) {
        Assignment.Builder next = Assignment.builder(target.epoch(), target.shardCount());
        for (int shard = 0; shard < base.shardCount().value(); shard++) {
            int holder = base.releasing(shard).orElse(Assignment.NOBODY);
            int owner = base.owner(shard).orElse(Assignment.NOBODY);
            int wanted = target.owner(shard).orElse(Assignment.NOBODY);
            int grantedTo = Assignment.NOBODY;
            int releasedBy = Assignment.NOBODY;
            if (holder != Assignment.NOBODY) {
                if (releases.released(shard, holder) || expired.test(holder)) {
                    grantedTo = wanted;
                } else {
                    releasedBy = holder;
                }
            } else if (owner == Assignment.NOBODY || owner == wanted || expired.test(owner)) {
                grantedTo = wanted;
            } else {
                releasedBy = owner;
            }
            place(next, shard, grantedTo, releasedBy, target.standbys(shard));
        }
        return next;
    }

    private static void place(Assignment.Builder next, int shard, int grantedTo, int releasedBy, int[] standbys) {
        if (grantedTo != Assignment.NOBODY) {
            next.owner(shard, grantedTo);
        }
        if (releasedBy != Assignment.NOBODY) {
            next.releasing(shard, releasedBy);
        }
        next.standbys(shard, Arrays.stream(standbys).filter(node -> node != grantedTo && node != releasedBy).toArray());
    }

    /**
     * Whether two assignments put the same nodes in the same places, whatever their epochs.
     */
    static boolean sameShards(Assignment a, Assignment b) {
        if (!a.shardCount().equals(b.shardCount())) {
            return false;
        }
        for (int shard = 0; shard < a.shardCount().value(); shard++) {
            if (!a.owner(shard).equals(b.owner(shard)) || !a.releasing(shard).equals(b.releasing(shard))
                    || !Arrays.equals(a.standbys(shard), b.standbys(shard))) {
                return false;
            }
        }
        return true;
    }
}
