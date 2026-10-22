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
 * The acknowledged handover on virtual time, with exclusive ownership checked after every event: no shard is ever
 * acted on by two nodes, each under a live lease, at the same instant.
 */
class AcknowledgedSimulationTest {

    private static final long SECOND = 1_000;
    private static final long LEASE = 10 * SECOND;
    private static final long GRACE = 30 * SECOND;

    @Test
    void a_first_election_assigns_every_shard_under_live_leases() {
        SimCluster cluster = SimCluster.acknowledged(1, 3).start();
        cluster.network.loss(0.1);

        cluster.election.elect(1);

        assertThat(cluster.time.runUntil(cluster::converged, 10 * SECOND)).isTrue();
    }

    @Test
    void a_clean_stop_moves_its_shards_at_once_and_never_overlaps() {
        SimCluster cluster = settled(2, 3);

        cluster.stop(3);

        assertThat(cluster.time.runUntil(cluster::converged, 2 * SECOND)).isTrue();
    }

    /**
     * A leader counts a departed node's lease as expired at once, which is safe only because closing stops it first.
     */
    @Test
    void closing_a_node_stops_it_and_tells_the_listener_before_returning() {
        SimCluster cluster = settled(7, 3);
        int acting = cluster.node(3).ownedShards().length;

        cluster.node(3).close();

        assertThat(cluster.node(3).ownedShards()).isEmpty();
        assertThat(cluster.node(3).leaseRemaining()).isEmpty();
        assertThat(cluster.trace().get(cluster.trace().size() - 1)).contains("node 3#1").endsWith("-" + acting);
    }

    /**
     * Whether the successor hears the leader leave before or after its own election is a race, so several seeds cover
     * both orders. Two seconds allow for a late event; waiting out a lease would take ten.
     */
    @Test
    void a_leader_that_stops_cleanly_has_its_shards_moved_without_waiting_out_a_lease() {
        for (long seed = 1; seed <= 20; seed++) {
            SimCluster cluster = settled(seed, 5);

            cluster.stop(1);

            assertThat(cluster.time.runUntil(cluster::converged, 2 * SECOND)).as("seed %s", seed).isTrue();
        }
    }

    @Test
    void a_leader_crash_stops_no_other_node_and_its_shards_wait_for_the_grace() {
        SimCluster cluster = settled(4, 5);
        int[] survivors = {2, 3, 4, 5};
        int before = acting(cluster, survivors);

        cluster.crash(1);

        for (long waited = 0; waited < GRACE; waited += 100) {
            assertThat(acting(cluster, survivors)).as("after %sms", waited).isEqualTo(before);
            cluster.time.run(100);
        }
        assertThat(cluster.time.runUntil(cluster::converged, SimElection.PROBE_TIMEOUT_MILLIS + 2 * LEASE)).isTrue();
    }

    /**
     * The old leader and one follower never hear of the election: the follower keeps renewing with a leader the
     * cluster has replaced, which must not keep its lease alive past that leader's own.
     */
    @Test
    void a_deposed_leader_cannot_keep_a_follower_acting_past_its_own_lease() {
        SimCluster cluster = settled(5, 5);
        cluster.election.hold(1);
        cluster.election.hold(3);

        cluster.election.silence(1);
        cluster.election.silence(3);
        cluster.time.run(LEASE + SECOND);

        assertThat(cluster.node(3).ownedShards()).as("its lease ended with its leader's").isEmpty();
        assertThat(cluster.time.runUntil(() -> cluster.node(2).assignment().get().ownedBy(3).length == 0,
                SimElection.PROBE_TIMEOUT_MILLIS + GRACE + LEASE)).as("its shards moved, without overlap").isTrue();
    }

    @Test
    void a_leader_whose_quorum_went_quiet_moves_no_expired_holders_shards() {
        SimCluster cluster = settled(6, 5);
        int[] held = cluster.node(1).assignment().get().ownedBy(4);
        cluster.election.quorumQuiet(1);

        cluster.crash(4);
        cluster.time.run(SimElection.PROBE_TIMEOUT_MILLIS + GRACE + 2 * LEASE);

        assertThat(cluster.node(1).assignment().get().ownedBy(4)).as("not even released yet").isEmpty();
        for (int shard : held) {
            assertThat(cluster.node(1).assignment().get().owner(shard)).as("shard %s", shard).isEmpty();
        }
        cluster.election.quorumHeard(1);
        assertThat(cluster.time.runUntil(cluster::converged, SECOND)).as("moved once a quorum answered").isTrue();
    }

    private static int acting(SimCluster cluster, int... ids) {
        int total = 0;
        for (int id : ids) {
            total += cluster.node(id).ownedShards().length;
        }
        return total;
    }

    @Test
    void a_node_that_joins_takes_its_share_through_releases_without_overlap() {
        SimCluster cluster = settled(3, 3);
        cluster.stop(3);
        cluster.time.runUntil(cluster::converged, 2 * SECOND);

        cluster.restart(3);

        assertThat(cluster.time.runUntil(() -> cluster.converged() && cluster.node(3).ownedShards().length >= 21,
                10 * SECOND)).isTrue();
    }

    @Test
    void a_crashed_owner_is_replaced_after_its_lease_and_grace_and_not_before() {
        SimCluster cluster = settled(4, 3);

        cluster.crash(3);

        assertThat(cluster.time.runUntil(cluster::converged, SimElection.PROBE_TIMEOUT_MILLIS + GRACE - SECOND))
                .as("still within the silence grace").isFalse();
        assertThat(cluster.time.runUntil(cluster::converged, LEASE)).isTrue();
    }

    @Test
    void an_owner_that_wakes_from_a_long_pause_has_already_stopped() {
        SimCluster cluster = settled(5, 3);
        int[] before = cluster.node(3).ownedShards();
        assertThat(before).isNotEmpty();

        cluster.pause(3);
        assertThat(cluster.time.runUntil(() -> cluster.node(1).assignment().get().ownedBy(3).length == 0,
                SimElection.PROBE_TIMEOUT_MILLIS + GRACE + 2 * LEASE)).as("its shards were given away").isTrue();
        cluster.resume(3);

        assertThat(cluster.node(3).ownedShards())
                .as("before it has processed a single event: its lease ran out during the pause").isEmpty();
        assertThat(cluster.time.runUntil(cluster::converged, 5 * LEASE)).isTrue();
    }

    @Test
    void a_new_leader_that_missed_a_publication_plans_from_the_newest_one_its_followers_hold() {
        SimCluster cluster = settled(6, 4);
        cluster.election.hold(2);
        cluster.stop(4);
        cluster.time.run(2 * SECOND);
        Epoch missed = cluster.node(3).epoch().get();
        int[] givenTo3 = cluster.node(3).assignment().get().ownedBy(3);
        assertThat(cluster.node(2).epoch().get()).as("node 2 did not hear it").isNotEqualTo(missed);

        cluster.crash(1);
        cluster.election.elect(2);
        cluster.election.releaseNewestFirst(2);

        assertThat(cluster.time.runUntil(() -> cluster.node(2).epoch().get().term() == 2, 2 * LEASE))
                .as("it planned once it heard every member or ran out the crashed one's lease").isTrue();
        assertThat(cluster.node(2).assignment().get().ownedBy(3)).as("what node 3 was given in the version node 2"
                + " missed is still node 3's").contains(givenTo3);
        assertThat(cluster.time.runUntil(cluster::converged, SimElection.PROBE_TIMEOUT_MILLIS + GRACE + 2 * LEASE))
                .as("node 1's shards wait out its silence and lease").isTrue();
    }

    @Test
    void any_mix_of_crashes_stops_restarts_pauses_and_partitions_never_overlaps() {
        for (long seed = 1; seed <= 300; seed++) {
            assertThat(chaos(seed, -1)).as("seed %s", seed).isTrue();
        }
    }

    @Test
    void the_same_chaos_with_weights_zones_and_redeclarations_never_overlaps() {
        for (long seed = 1; seed <= 100; seed++) {
            assertThat(chaosCluster(seed, -1, true).converged()).as("seed %s", seed).isTrue();
        }
    }

    /**
     * Each of these once left a node skipping the version that gave a shard back to it and released it again: the
     * leader had forgotten the first confirmation, and the node never sent another.
     */
    @Test
    void a_release_given_back_and_taken_again_unseen_is_confirmed_again() {
        for (long seed : new long[] {855, 1940}) {
            assertThat(chaos(seed, -1)).as("seed %s", seed).isTrue();
        }
    }

    /**
     * One seed of random disturbances, then everything healed and restarted: whether it converged. A traced shard
     * prints its history, for following a failing seed.
     */
    static boolean chaos(long seed, int tracedShard) {
        return chaosCluster(seed, tracedShard, false).converged();
    }

    /**
     * Weighted, the nodes declare mixed weights and zones, one of them draining, and redeclare at random between
     * disturbances; unweighted runs draw nothing extra from the seed, so a seed means the same run as before.
     */
    static SimCluster chaosCluster(long seed, int tracedShard, boolean weighted) {
        SimCluster cluster = SimCluster.acknowledged(seed, 5);
        cluster.traceShard(tracedShard);
        if (weighted) {
            int[] weights = {1, 2, 1, 3, 0};
            for (int id = 1; id <= 5; id++) {
                cluster.declare(id, weights[id - 1], "zone-" + (id % 3));
            }
        }
        cluster.start();
        cluster.network.loss(0.05);
        cluster.election.elect(1);
        Random random = new Random(seed);
        List<Integer> paused = new ArrayList<>();
        for (int step = 0; step < 30; step++) {
            disturb(cluster, random, paused);
            if (weighted && random.nextInt(4) == 0) {
                cluster.declare(1 + random.nextInt(5), random.nextInt(4), "zone-" + random.nextInt(3));
            }
            cluster.time.run(SECOND + random.nextInt(5_000));
        }
        paused.forEach(cluster::resume);
        cluster.network.heal();
        cluster.network.loss(0);
        cluster.ids().forEach(cluster::restart);
        cluster.time.runUntil(cluster::converged, 3 * GRACE);
        return cluster;
    }

    private static void disturb(SimCluster cluster, Random random, List<Integer> paused) {
        List<Integer> up = new ArrayList<>();
        List<Integer> down = new ArrayList<>();
        cluster.ids().forEach(id -> (cluster.isRunning(id) && !paused.contains(id) ? up : down).add(id));
        switch (random.nextInt(7)) {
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
                for (int id : down) {
                    if (!paused.contains(id)) {
                        cluster.restart(id);
                        break;
                    }
                }
                break;
            case 3:
                cluster.network.sever(up.get(random.nextInt(up.size())), cluster.ids().get(random.nextInt(cluster.ids().size())));
                break;
            case 4:
                cluster.election.elect(up.get(random.nextInt(up.size())));
                break;
            case 5:
                if (up.size() > 2) {
                    int id = up.get(random.nextInt(up.size()));
                    cluster.pause(id);
                    paused.add(id);
                } else if (!paused.isEmpty()) {
                    cluster.resume(paused.remove(0));
                }
                break;
            default:
                if (!paused.isEmpty()) {
                    cluster.resume(paused.remove(0));
                }
                cluster.network.heal();
                break;
        }
    }

    private static SimCluster settled(long seed, int size) {
        SimCluster cluster = SimCluster.acknowledged(seed, size).start();
        cluster.election.elect(1);
        assertThat(cluster.time.runUntil(cluster::converged, 10 * SECOND)).isTrue();
        return cluster;
    }
}
