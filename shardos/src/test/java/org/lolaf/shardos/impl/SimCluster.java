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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Placement;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;

/**
 * Shardos nodes on one virtual clock, a simulated network and a modelled election, every invariant checked after
 * every event. A seed fixes the whole run.
 */
final class SimCluster {

    private static final byte[] SECRET = "a-simulated-cluster-secret".getBytes(StandardCharsets.UTF_8);
    private static final long SETTLE_MILLIS = 10_000;
    private static final int NOT_TRACING = -1;

    final SimTime time;
    final SimNetwork network;
    final SimElection election;
    private final List<Integer> ids;
    private final ShardCount shardCount;
    private final Duration silenceGrace;
    private final SimInvariants invariants;
    private final Handover handover;
    private final Map<Integer, SimLoop> loops;
    private final Map<Integer, Shardos> running;
    private final Map<Integer, Integer> incarnations;
    private final List<String> trace;
    private final Map<Integer, Member> declared;
    private final List<Integer> paused;
    private Placement placement;
    private int tracedShard;
    private String lastTraced;

    SimCluster(long seed, int size, ShardCount shardCount, Duration silenceGrace, Handover handover) {
        this.time = new SimTime(seed);
        this.ids = IntStream.rangeClosed(1, size).boxed().collect(Collectors.toList());
        this.network = new SimNetwork(time);
        this.election = new SimElection(time, ids);
        this.shardCount = shardCount;
        this.silenceGrace = silenceGrace;
        this.handover = handover;
        this.invariants = new SimInvariants(handover == Handover.ACKNOWLEDGED);
        this.loops = new TreeMap<>();
        this.running = new TreeMap<>();
        this.incarnations = new TreeMap<>();
        this.trace = new ArrayList<>();
        this.declared = new TreeMap<>();
        this.paused = new ArrayList<>();
        this.placement = Placement.spread();
        this.tracedShard = NOT_TRACING;
        this.lastTraced = "";
        time.afterEach(() -> {
            traceShardChange();
            invariants.check(views());
        });
    }

    static SimCluster of(long seed, int size) {
        return new SimCluster(seed, size, ShardCount.of(64), Duration.ofSeconds(30), Handover.FENCED);
    }

    static SimCluster acknowledged(long seed, int size) {
        return new SimCluster(seed, size, ShardCount.of(64), Duration.ofSeconds(30), Handover.ACKNOWLEDGED);
    }

    /**
     * A stop-the-world pause: the node runs nothing and answers nothing, while the election hears nothing from it.
     */
    void pause(int id) {
        note("pause " + id);
        paused.add(id);
        loops.get(id).freeze();
        network.deafen(id, true);
        election.silence(id);
    }

    void resume(int id) {
        note("resume " + id);
        paused.remove(Integer.valueOf(id));
        network.deafen(id, false);
        loops.get(id).thaw();
        election.unsilence(id);
    }

    SimCluster start() {
        ids.forEach(this::launch);
        return this;
    }

    /**
     * Started, node 1 elected, and converged on its first assignment.
     */
    SimCluster settle() {
        start();
        election.elect(1);
        assertThat(time.runUntil(this::converged, SETTLE_MILLIS)).isTrue();
        return this;
    }

    void resumeAll() {
        List.copyOf(paused).forEach(this::resume);
    }

    /**
     * One random crash, stop, restart, partition, election, pause or heal, leaving at least two nodes up.
     */
    void disturb(Random random) {
        List<Integer> up = new ArrayList<>();
        List<Integer> down = new ArrayList<>();
        ids.forEach(id -> (isRunning(id) && !paused.contains(id) ? up : down).add(id));
        switch (random.nextInt(7)) {
            case 0:
                if (up.size() > 2) {
                    crash(anyOf(up, random));
                }
                break;
            case 1:
                if (up.size() > 2) {
                    stop(anyOf(up, random));
                }
                break;
            case 2:
                down.stream().filter(id -> !paused.contains(id)).findFirst().ifPresent(this::restart);
                break;
            case 3:
                network.sever(anyOf(up, random), anyOf(ids, random));
                break;
            case 4:
                // A new term while the old leader is still up and serving: it hears it lost only after a delay.
                election.elect(anyOf(up, random));
                break;
            case 5:
                if (up.size() > 2) {
                    pause(anyOf(up, random));
                } else if (!paused.isEmpty()) {
                    resume(paused.get(0));
                }
                break;
            default:
                if (!paused.isEmpty()) {
                    resume(paused.get(0));
                }
                network.heal();
                break;
        }
    }

    private static int anyOf(List<Integer> ids, Random random) {
        return ids.get(random.nextInt(ids.size()));
    }

    void crash(int id) {
        note("crash " + id);
        Shardos node = running.remove(id);
        if (node != null) {
            node.close();
            election.crash(id);
        }
    }

    void stop(int id) {
        note("stop " + id);
        Shardos node = running.remove(id);
        if (node != null) {
            node.close();
            election.stop(id);
        }
    }

    void restart(int id) {
        note("restart " + id);
        if (!running.containsKey(id)) {
            launch(id);
        }
    }

    boolean isRunning(int id) {
        return running.containsKey(id);
    }

    Shardos node(int id) {
        return running.get(id);
    }

    List<Integer> ids() {
        return ids;
    }

    List<String> trace() {
        return List.copyOf(trace);
    }

    /**
     * Every running node holds the same assignment, it is the latest the election published, and every shard is owned
     * by a running node.
     */
    SimCluster declare(int id, int weight, String zone) {
        declared.put(id, Member.of(id, weight, zone));
        Shardos node = running.get(id);
        if (node != null) {
            node.declare(weight, zone);
        }
        return this;
    }

    Member declared(int id) {
        return declared.getOrDefault(id, Member.of(id));
    }

    SimCluster placement(Placement placement) {
        this.placement = placement;
        return this;
    }

    boolean converged() {
        if (running.isEmpty() || election.leader() < 0) {
            return false;
        }
        Optional<Assignment> first = running.values().iterator().next().assignment();
        if (first.isEmpty() || first.get().epoch().term() != election.term()) {
            return false;
        }
        for (Shardos node : running.values()) {
            if (!node.assignment().equals(first)) {
                return false;
            }
        }
        if (!shardCount.shards().allMatch(shard -> running.containsKey(first.get().owner(shard).orElse(Assignment.NOBODY)))) {
            return false;
        }
        for (Map.Entry<Integer, Shardos> node : running.entrySet()) {
            if (!Arrays.equals(node.getValue().ownedShards(), first.get().ownedBy(node.getKey()))) {
                return false;
            }
        }
        return true;
    }

    private void launch(int id) {
        int incarnation = incarnations.merge(id, 1, Integer::sum);
        Shardos node = new DefaultShardos(ShardosSettings.builder()
                .coordinator(election.coordinatorFor(id))
                .transport(network.transportFor(id))
                .shardCount(shardCount)
                .silenceGrace(silenceGrace)
                .handover(handover)
                .placement(placement)
                .weight(declared(id).weight())
                .zone(declared(id).zone())
                .leaseDuration(Duration.ofSeconds(10))
                .secret(SECRET)
                .listener((acquired, released, epoch) -> trace.add(time.now() + " node " + id + "#" + incarnation
                        + " " + epoch.term() + "/" + epoch.version() + " +" + acquired.length + " -" + released.length))
                .build(), loop(id), new Random(time.random().nextLong()));
        running.put(id, node);
        node.start();
    }

    /**
     * Prints every change in any node's view of one shard, and every disturbance: for following one failing seed.
     */
    void traceShard(int shard) {
        this.tracedShard = shard;
    }

    void note(String what) {
        if (tracedShard != NOT_TRACING) {
            System.out.println("TRACE " + time.now() + " " + what);
        }
    }

    private void traceShardChange() {
        if (tracedShard == NOT_TRACING) {
            return;
        }
        StringBuilder state = new StringBuilder();
        running.forEach((id, node) -> state.append(" n").append(id).append("=")
                .append(node.assignment().map(held -> held.epoch().term() + "/" + held.epoch().version()
                        + " owner " + held.owner(tracedShard).orElse(-1)
                        + " releasing " + held.releasing(tracedShard).orElse(-1)).orElse("-"))
                .append(Shards.contains(node.ownedShards(), tracedShard) ? " ACTS" : ""));
        String now = state.toString();
        if (!now.equals(lastTraced)) {
            lastTraced = now;
            note("leader " + election.leader() + " term " + election.term() + now);
        }
    }

    private SimLoop loop(int id) {
        SimLoop loop = new SimLoop(time);
        loops.put(id, loop);
        return loop;
    }

    private List<SimInvariants.View> views() {
        List<SimInvariants.View> views = new ArrayList<>();
        running.forEach((id, node) -> views.add(new SimInvariants.View(id, incarnations.get(id), node.assignment(),
                node.ownedShards())));
        return views;
    }
}
