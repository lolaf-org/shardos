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

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.ShardCount;

/**
 * Every invariant can fire: one that nothing can trip is decoration.
 */
class SimInvariantsTest {

    private static final ShardCount SHARDS = ShardCount.of(2);

    @Test
    void two_assignments_under_one_epoch_are_caught() {
        SimInvariants invariants = new SimInvariants(false);

        assertThatThrownBy(() -> invariants.check(List.of(
                view(1, 1, assignment(Epoch.of(3, 1), 1, 2)),
                view(2, 1, assignment(Epoch.of(3, 1), 2, 1)))))
                .hasMessageContaining("two different assignments under");
    }

    @Test
    void a_node_going_back_to_an_older_epoch_is_caught() {
        SimInvariants invariants = new SimInvariants(false);
        invariants.check(List.of(view(1, 1, assignment(Epoch.of(3, 2), 1, 1))));

        assertThatThrownBy(() -> invariants.check(List.of(view(1, 1, assignment(Epoch.of(3, 1), 1, 1)))))
                .hasMessageContaining("went back");
    }

    @Test
    void a_restarted_node_starts_its_history_again() {
        SimInvariants invariants = new SimInvariants(false);
        invariants.check(List.of(view(1, 1, assignment(Epoch.of(3, 2), 1, 1))));

        assertThatCode(() -> invariants.check(List.of(view(1, 2, assignment(Epoch.of(3, 1), 1, 1)))))
                .as("a fresh incarnation may first hold something older").doesNotThrowAnyException();
    }

    @Test
    void two_owners_at_once_are_caught_only_when_ownership_must_be_exclusive() {
        List<SimInvariants.View> overlap = List.of(
                view(1, 1, assignment(Epoch.of(3, 1), 1, 1)),
                view(2, 1, assignment(Epoch.of(3, 2), 2, 1)));

        assertThatCode(() -> new SimInvariants(false).check(overlap))
                .as("fenced: the slower node overlaps until it applies").doesNotThrowAnyException();
        assertThatThrownBy(() -> new SimInvariants(true).check(overlap))
                .hasMessageContaining("is acted on by node 1 and node 2 at once");
    }

    private static SimInvariants.View view(int id, int incarnation, Assignment held) {
        return new SimInvariants.View(id, incarnation, Optional.of(held), held.ownedBy(id));
    }

    private static Assignment assignment(Epoch epoch, int... owners) {
        Assignment.Builder builder = Assignment.builder(epoch, SHARDS);
        for (int shard = 0; shard < owners.length; shard++) {
            builder.owner(shard, owners[shard]);
        }
        return builder.build();
    }
}
