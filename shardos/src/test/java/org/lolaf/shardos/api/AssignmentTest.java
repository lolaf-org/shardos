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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class AssignmentTest {

    private final Assignment.Builder builder = Assignment.builder(Epoch.of(3, 2), ShardCount.of(4));

    @Test
    void a_shard_starts_with_nobody() {
        Assignment assignment = builder.build();

        assertThat(assignment.owner(0)).isEmpty();
        assertThat(assignment.releasing(0)).isEmpty();
        assertThat(assignment.standbys(0)).isEmpty();
    }

    @Test
    void owners_releasing_nodes_and_standbys_read_back() {
        Assignment assignment = builder.owner(0, 1).owner(1, 2).owner(3, 1).releasing(2, 5).standbys(0, 2, 3).build();

        assertThat(assignment.owner(0)).hasValue(1);
        assertThat(assignment.releasing(2)).hasValue(5);
        assertThat(assignment.owner(2)).isEmpty();
        assertThat(assignment.standbys(0)).containsExactly(2, 3);
        assertThat(assignment.ownedBy(1)).containsExactly(0, 3);
        assertThat(assignment.ownedBy(9)).isEmpty();
    }

    @Test
    void a_shard_is_never_owned_while_it_is_being_released() {
        builder.owner(1, 2).releasing(1, 3);

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("granted only once released");
    }

    @Test
    void a_node_cannot_stand_by_for_a_shard_it_owns_or_is_releasing() {
        assertThatThrownBy(() -> Assignment.builder(Epoch.of(1, 1), ShardCount.of(1)).owner(0, 2).standbys(0, 2).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Assignment.builder(Epoch.of(1, 1), ShardCount.of(1)).releasing(0, 2).standbys(0, 2).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void out_of_range_shards_nodes_and_standby_lists_are_refused() {
        assertThatThrownBy(() -> builder.owner(4, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.owner(0, -1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.owner(0, Assignment.MAX_NODE_ID + 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.standbys(0, 1, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.standbys(0, new int[Assignment.MAX_STANDBYS + 1]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void an_acknowledged_handover_needs_a_lease_and_a_fenced_one_defaults_to_none() {
        assertThat(builder.build().handover()).isEqualTo(Handover.FENCED);
        assertThat(builder.build().leaseMillis()).isZero();
        assertThatThrownBy(() -> builder.handover(Handover.ACKNOWLEDGED, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> builder.handover(Handover.FENCED, -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void an_assignment_is_not_changed_by_its_builder_or_by_what_it_hands_out() {
        Assignment assignment = builder.owner(0, 1).standbys(0, 2).build();
        builder.owner(0, 7);
        assignment.standbys(0)[0] = 9;

        assertThat(assignment.owner(0)).hasValue(1);
        assertThat(assignment.standbys(0)).containsExactly(2);
    }
}
