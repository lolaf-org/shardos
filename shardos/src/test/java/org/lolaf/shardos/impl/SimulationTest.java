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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Epoch;

/**
 * Whole clusters on virtual time, every invariant checked after every event.
 */
class SimulationTest {

    private static final long SECOND = 1_000;
    private static final long GRACE = 30 * SECOND;

    @Test
    void a_cluster_converges_after_its_first_election_despite_loss() {
        SimCluster cluster = SimCluster.of(1, 3).start();
        cluster.network.loss(0.2);

        cluster.election.elect(1);

        assertThat(cluster.time.runUntil(cluster::converged, 10 * SECOND)).isTrue();
        assertThat(cluster.node(2).ownedShards().length + cluster.node(3).ownedShards().length
                + cluster.node(1).ownedShards().length).isEqualTo(64);
    }

    @Test
    void a_seed_repeats_exactly() {
        assertThat(eventfulRun(42)).isEqualTo(eventfulRun(42)).isNotEqualTo(eventfulRun(43));
    }

    @Test
    void a_follower_cut_off_from_the_leader_catches_up_once_it_can_reach_it() {
        SimCluster cluster = SimCluster.of(2, 3).start();
        cluster.network.sever(1, 2);

        cluster.election.elect(1);
        cluster.time.run(5 * SECOND);

        assertThat(cluster.node(2).assignment()).as("it was told, but cannot fetch").isEmpty();
        cluster.network.heal();
        assertThat(cluster.time.runUntil(cluster::converged, 5 * SECOND)).isTrue();
    }

    @Test
    void a_late_announcement_from_a_replaced_leader_is_never_applied() {
        SimCluster cluster = settled(9, 4);
        cluster.election.hold(3);
        cluster.stop(4);
        cluster.time.run(SECOND);
        Epoch fromTheOldLeader = cluster.node(1).epoch().get();

        // Node 1 is replaced without hearing it, so it keeps serving fromTheOldLeader; node 3 then hears everything
        // newest first, the old leader's announcement last.
        cluster.election.hold(1);
        cluster.election.elect(2);
        cluster.time.run(SECOND);
        cluster.election.releaseNewestFirst(3);
        cluster.time.run(3 * SECOND);

        assertThat(cluster.node(3).epoch().get().term())
                .as("it applied the new leader's assignment, and the older one announced after it changed nothing")
                .isEqualTo(cluster.election.term())
                .isGreaterThan(fromTheOldLeader.term());
    }

    // ------------------------------------------------------------------ membership, on virtual time

    @Test
    void a_clean_stop_moves_its_shards_at_once() {
        SimCluster cluster = settled(3, 3);

        cluster.stop(3);

        assertThat(cluster.time.runUntil(cluster::converged, SECOND)).as("well inside a second").isTrue();
    }

    @Test
    void a_crash_moves_its_shards_only_after_the_grace_period() {
        SimCluster cluster = settled(4, 3);

        cluster.crash(3);

        assertThat(cluster.time.runUntil(cluster::converged, PROBE() + GRACE - SECOND))
                .as("unreachable after the probe timeout, but not yet gone").isFalse();
        assertThat(cluster.time.runUntil(cluster::converged, 3 * SECOND)).isTrue();
    }

    @Test
    void a_node_back_before_the_grace_period_keeps_its_shards() {
        SimCluster cluster = settled(5, 3);
        Epoch before = cluster.node(1).epoch().get();
        int[] shardsOf3 = cluster.node(1).assignment().get().ownedBy(3);

        cluster.crash(3);
        cluster.time.run(10 * SECOND);
        cluster.restart(3);
        cluster.time.run(GRACE + 10 * SECOND);

        assertThat(cluster.node(1).epoch()).as("a pause, not a departure: nothing republished").hasValue(before);
        assertThat(cluster.node(3).ownedShards()).isEqualTo(shardsOf3);
    }

    @Test
    void a_flapping_node_restarts_its_grace_period() {
        SimCluster cluster = settled(6, 3);
        Epoch before = cluster.node(1).epoch().get();

        cluster.crash(3);
        cluster.time.run(20 * SECOND);
        cluster.restart(3);
        cluster.time.run(SECOND);
        cluster.crash(3);
        cluster.time.run(20 * SECOND);

        assertThat(cluster.node(1).epoch())
                .as("silent for 39 seconds in all, never for the whole grace period at once").hasValue(before);
        assertThat(cluster.time.runUntil(cluster::converged, GRACE)).isTrue();
    }

    @Test
    void a_node_that_comes_back_gets_its_share_again() {
        SimCluster cluster = settled(7, 3);
        cluster.stop(3);
        cluster.time.runUntil(cluster::converged, SECOND);

        cluster.restart(3);

        assertThat(cluster.time.runUntil(() -> cluster.converged() && cluster.node(3).ownedShards().length >= 21,
                5 * SECOND)).isTrue();
    }

    @Test
    void a_new_leader_leaves_out_a_node_it_saw_leave_before_it_led() {
        SimCluster cluster = settled(8, 3);
        cluster.stop(3);
        cluster.time.runUntil(cluster::converged, SECOND);

        cluster.stop(1);

        assertThat(cluster.time.runUntil(cluster::converged, 5 * SECOND)).isTrue();
        assertThat(cluster.node(2).ownedShards()).hasSize(64);
    }

    // ------------------------------------------------------------------ chaos

    @Test
    void any_mix_of_crashes_stops_restarts_and_partitions_converges_once_it_stops() {
        for (long seed = 1; seed <= 40; seed++) {
            SimCluster cluster = SimCluster.of(seed, 5).start();
            cluster.network.loss(0.05);
            cluster.election.elect(1);
            Random random = new Random(seed);
            for (int step = 0; step < 40; step++) {
                disturb(cluster, random);
                cluster.time.run(SECOND + random.nextInt(3_000));
            }
            cluster.network.heal();
            cluster.network.loss(0);
            cluster.ids().forEach(cluster::restart);

            assertThat(cluster.time.runUntil(cluster::converged, 2 * GRACE)).as("seed %s", seed).isTrue();
        }
    }

    private static void disturb(SimCluster cluster, Random random) {
        List<Integer> up = new ArrayList<>();
        List<Integer> down = new ArrayList<>();
        cluster.ids().forEach(id -> (cluster.isRunning(id) ? up : down).add(id));
        int id = cluster.ids().get(random.nextInt(cluster.ids().size()));
        switch (random.nextInt(6)) {
            case 0:
                if (up.size() > 2) {
                    cluster.crash(up.get(random.nextInt(up.size())));
                }
                break;
            case 1:
                if (up.size() > 2) {
                    cluster.stop(up.get(random.nextInt(up.size())));
                }
                break;
            case 2:
                if (!down.isEmpty()) {
                    cluster.restart(down.get(random.nextInt(down.size())));
                }
                break;
            case 3:
                cluster.network.sever(id, cluster.ids().get(random.nextInt(cluster.ids().size())));
                break;
            case 4:
                // A new term while the old leader is still up and serving: it hears it lost only after a delay.
                cluster.election.elect(up.get(random.nextInt(up.size())));
                break;
            default:
                cluster.network.heal();
                break;
        }
    }

    private static List<String> eventfulRun(long seed) {
        SimCluster cluster = SimCluster.of(seed, 4).start();
        cluster.network.loss(0.1);
        cluster.election.elect(2);
        cluster.time.run(3 * SECOND);
        cluster.stop(2);
        cluster.time.run(3 * SECOND);
        cluster.crash(4);
        cluster.time.run(GRACE + 5 * SECOND);
        return cluster.trace();
    }

    private static SimCluster settled(long seed, int size) {
        SimCluster cluster = SimCluster.of(seed, size).start();
        cluster.election.elect(1);
        assertThat(cluster.time.runUntil(cluster::converged, 5 * SECOND)).isTrue();
        return cluster;
    }

    private static long PROBE() {
        return SimElection.PROBE_TIMEOUT_MILLIS;
    }
}
