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
package org.lolaf.shardos.api;

import java.util.Collection;
import java.util.Optional;
import java.util.function.IntFunction;

import org.lolaf.shardos.impl.AffinityPlacement;
import org.lolaf.shardos.impl.StandbyPlacement;

/**
 * Decides which member owns each shard, and which stand by for it.
 *
 * <p>The leader calls it whenever members or their attributes change, handing it the assignment in force so that it
 * can move as few shards as possible. It must be deterministic: a new leader computing from the same input must reach
 * the same answer, or a leader change would reshuffle shards for nothing.
 */
public interface Placement {

    /**
     * @param previous the assignment in force, empty for the first one; it has the same shard count
     */
    Assignment place(Epoch epoch, ShardCount shardCount, Collection<Member> members, Optional<Assignment> previous);

    /**
     * Shares in proportion to weight, moving only the shards a change of shares forces off a member. A lost zone's
     * shards go to whoever is furthest below its share, so they are spread rather than piled onto one node.
     */
    static Placement spread() {
        return new AffinityPlacement(shard -> null);
    }

    /**
     * Each shard goes to a member of its preferred zone, shares by weight within that zone. A shard without a
     * preference, or whose zone has no member, is spread over everyone.
     *
     * @param preferredZone a shard's zone, or null for none
     */
    static Placement affinity(IntFunction<String> preferredZone) {
        return new AffinityPlacement(preferredZone);
    }

    /**
     * This placement's owners, plus up to {@code count} standbys per shard: in other zones than the owner and than
     * each other whenever the members allow, the standby load balanced, and a standby kept while it stays valid.
     */
    default Placement withStandbys(int count) {
        return new StandbyPlacement(this, count);
    }
}
