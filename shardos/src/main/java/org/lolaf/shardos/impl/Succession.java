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
import java.util.OptionalInt;

import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Node;

/**
 * The leaderships this node was told of, in term order.
 */
final class Succession {

    private static final long NO_TERM = -1;

    private long newestTerm;
    private long currentTerm;
    private int lastLeader;
    private long lastLeaderTerm;
    private long leaderLeftInTerm;

    Succession() {
        this.currentTerm = NO_TERM;
        this.lastLeader = Assignment.NOBODY;
        this.leaderLeftInTerm = NO_TERM;
    }

    /**
     * False for a leadership reported out of order, after a newer one: it is history, and acting on it would chase a
     * node that no longer leads.
     */
    boolean acceptIfNewest(long term) {
        if (term < newestTerm) {
            return false;
        }
        newestTerm = term;
        return true;
    }

    boolean isCurrent(long term) {
        return term == currentTerm;
    }

    /**
     * Follows a new leadership, and says which node, if any, is known to have left as the leader of the term just
     * before. Only that one can be trusted gone: it cannot rejoin that term, while a node that left earlier may have
     * restarted under a leadership this node never heard of.
     */
    OptionalInt advance(Optional<Node> leader, long term) {
        currentTerm = term;
        OptionalInt previousLeaderLeft = leaderLeftInTerm == lastLeaderTerm && lastLeaderTerm + 1 == term
                ? OptionalInt.of(lastLeader) : OptionalInt.empty();
        leader.ifPresent(node -> {
            lastLeader = node.id();
            lastLeaderTerm = term;
        });
        return previousLeaderLeft;
    }

    void departed(int nodeId) {
        if (nodeId == lastLeader) {
            leaderLeftInTerm = lastLeaderTerm;
        }
    }
}
