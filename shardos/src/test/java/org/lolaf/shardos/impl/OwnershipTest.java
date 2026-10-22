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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Ownership;
import org.lolaf.shardos.api.ShardCount;

class OwnershipTest {

    @Test
    void nothing_is_owned_before_the_first_assignment() {
        SimCluster cluster = SimCluster.of(1, 3).start();

        assertThat(cluster.node(1).ownership("customer-42")).isEmpty();
        assertThat(cluster.node(1).owns("customer-42")).isFalse();
    }

    @Test
    void every_node_agrees_who_owns_a_key_and_in_which_epoch() {
        SimCluster cluster = settled(2);
        int shard = ShardCount.of(64).shardOf("customer-42");

        Ownership seenBy1 = cluster.node(1).ownership("customer-42").get();

        assertThat(seenBy1.shard()).isEqualTo(shard);
        assertThat(seenBy1.epoch()).isEqualTo(cluster.node(1).epoch().get());
        int owner = seenBy1.owner().getAsInt();
        for (int id : cluster.ids()) {
            Ownership seen = cluster.node(id).ownership("customer-42").get();
            assertThat(seen.owner()).hasValue(owner);
            assertThat(seen.epoch()).isEqualTo(seenBy1.epoch());
            assertThat(seen.isMine()).as("node %s", id).isEqualTo(id == owner);
            assertThat(cluster.node(id).owns("customer-42")).isEqualTo(id == owner);
        }
    }

    @Test
    void a_shard_that_moves_is_owned_under_a_newer_epoch() {
        SimCluster cluster = settled(3);
        int shard = cluster.node(1).assignment().get().ownedBy(3)[0];
        Ownership before = cluster.node(1).ownership(shard).get();

        cluster.stop(3);
        cluster.time.runUntil(cluster::converged, 1_000);

        Ownership after = cluster.node(1).ownership(shard).get();
        assertThat(before.owner()).hasValue(3);
        assertThat(after.owner()).isPresent().isNotEqualTo(before.owner());
        assertThat(after.epoch().isAfter(before.epoch()))
                .as("the new owner's epoch is what lets a backend refuse the old one").isTrue();
    }

    private static SimCluster settled(long seed) {
        SimCluster cluster = SimCluster.of(seed, 3).start();
        cluster.election.elect(1);
        assertThat(cluster.time.runUntil(cluster::converged, 5_000)).isTrue();
        return cluster;
    }
}
