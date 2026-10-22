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

import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Placement;

/**
 * Weights and zones each node declares, reaching the leader's placement, under both handovers.
 */
class AttributesSimulationTest {

    private static final long SECOND = 1_000;

    @Test
    void declared_weights_set_each_nodes_share() {
        for (Handover handover : Handover.values()) {
            SimCluster cluster = cluster(1, handover).declare(3, 2, Member.DEFAULT_ZONE);

            settle(cluster);

            assertThat(shares(cluster)).as("%s", handover).containsExactly(Map.entry(1, 16), Map.entry(2, 16),
                    Map.entry(3, 32));
            assertThat(cluster.node(1).assignment().get().members()).as("carried in the assignment")
                    .contains(Member.of(3, 2, Member.DEFAULT_ZONE));
        }
    }

    @Test
    void declared_zones_reach_the_placement() {
        for (Handover handover : Handover.values()) {
            SimCluster cluster = cluster(2, handover).placement(Placement.spread().withStandbys(1))
                    .declare(1, 1, "a").declare(2, 1, "a").declare(3, 1, "b");

            settle(cluster);

            Assignment assignment = cluster.node(1).assignment().get();
            for (int shard = 0; shard < 64; shard++) {
                int owner = assignment.owner(shard).getAsInt();
                int standby = assignment.standbys(shard)[0];
                assertThat(zone(standby)).as("%s shard %s", handover, shard).isNotEqualTo(zone(owner));
            }
        }
    }

    @Test
    void a_node_declaring_weight_zero_at_runtime_is_drained() {
        for (Handover handover : Handover.values()) {
            SimCluster cluster = cluster(3, handover);
            settle(cluster);

            cluster.declare(3, 0, Member.DEFAULT_ZONE);

            assertThat(cluster.time.runUntil(() -> cluster.converged()
                    && cluster.node(3).assignment().get().ownedBy(3).length == 0, 5 * SECOND)).as("%s", handover).isTrue();
            assertThat(cluster.node(3).ownedShards()).isEmpty();
        }
    }

    /**
     * Three nodes of one weight split two zones' shares exactly as one zone's, so the change moves nothing; it is
     * published regardless, or the next leader would start from the old zone.
     */
    @Test
    void a_declaration_that_moves_no_shard_is_still_published() {
        for (Handover handover : Handover.values()) {
            SimCluster cluster = cluster(5, handover);
            settle(cluster);
            Map<Integer, Integer> before = shares(cluster);

            cluster.declare(3, 1, "b");

            assertThat(cluster.time.runUntil(() -> cluster.node(2).assignment().get().members()
                    .contains(Member.of(3, 1, "b")), 5 * SECOND)).as("%s", handover).isTrue();
            assertThat(shares(cluster)).isEqualTo(before);
        }
    }

    /**
     * A fenced leader plans the moment it is elected, before any node has announced to it, so only the weights carried
     * in the assignment keep it from reshuffling.
     */
    @Test
    void a_new_leader_places_with_the_weights_in_force_before_hearing_anyone() {
        SimCluster cluster = cluster(4, Handover.FENCED).declare(3, 2, Member.DEFAULT_ZONE);
        settle(cluster);
        Assignment before = cluster.node(1).assignment().get();

        cluster.election.elect(2);
        cluster.time.runUntil(() -> cluster.node(2).epoch().get().term() == cluster.election.term(), 5 * SECOND);

        Assignment first = cluster.node(2).assignment().get();
        for (int node = 1; node <= 3; node++) {
            assertThat(first.ownedBy(node)).as("node %s in the new leader's first assignment", node)
                    .containsExactly(before.ownedBy(node));
        }
    }

    private static SimCluster cluster(long seed, Handover handover) {
        return handover == Handover.FENCED ? SimCluster.of(seed, 3) : SimCluster.acknowledged(seed, 3);
    }

    /**
     * Until the assignment carries what every node declared: a fenced cluster's first leader places before hearing
     * anyone, and reshuffles once as their announcements arrive.
     */
    private static void settle(SimCluster cluster) {
        cluster.start();
        cluster.election.elect(1);
        assertThat(cluster.time.runUntil(() -> cluster.converged() && cluster.ids().stream().allMatch(id ->
                cluster.node(1).assignment().get().members().contains(cluster.declared(id))), 15 * SECOND)).isTrue();
    }

    private static Map<Integer, Integer> shares(SimCluster cluster) {
        Map<Integer, Integer> shares = new TreeMap<>();
        for (int id : cluster.ids()) {
            shares.put(id, cluster.node(id).ownedShards().length);
        }
        return shares;
    }

    private static String zone(int node) {
        return node == 3 ? "b" : "a";
    }
}
