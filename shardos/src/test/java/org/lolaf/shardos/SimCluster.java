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
package org.lolaf.shardos;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Shardos nodes on one virtual clock, a simulated network and a modelled election, every invariant checked after
 * every event. A seed fixes the whole run.
 */
final class SimCluster {

    private static final byte[] SECRET = "a-simulated-cluster-secret".getBytes(StandardCharsets.UTF_8);

    final SimTime time;
    final SimNetwork network;
    final SimElection election;
    private final List<Integer> ids;
    private final ShardCount shardCount;
    private final Duration silenceGrace;
    private final SimInvariants invariants;
    private final Map<Integer, Shardos> running = new TreeMap<>();
    private final Map<Integer, Integer> incarnations = new TreeMap<>();
    private final List<String> trace = new ArrayList<>();

    SimCluster(long seed, int size, ShardCount shardCount, Duration silenceGrace, boolean exclusiveOwnership) {
        this.time = new SimTime(seed);
        this.ids = IntStream.rangeClosed(1, size).boxed().collect(Collectors.toList());
        this.network = new SimNetwork(time);
        this.election = new SimElection(time, ids);
        this.shardCount = shardCount;
        this.silenceGrace = silenceGrace;
        this.invariants = new SimInvariants(exclusiveOwnership);
        time.afterEach(() -> invariants.check(views()));
    }

    static SimCluster of(long seed, int size) {
        return new SimCluster(seed, size, ShardCount.of(64), Duration.ofSeconds(30), false);
    }

    SimCluster start() {
        ids.forEach(this::launch);
        return this;
    }

    void crash(int id) {
        Shardos node = running.remove(id);
        if (node != null) {
            node.close();
            election.crash(id);
        }
    }

    void stop(int id) {
        Shardos node = running.remove(id);
        if (node != null) {
            node.close();
            election.stop(id);
        }
    }

    void restart(int id) {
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
        for (int shard = 0; shard < shardCount.value(); shard++) {
            if (first.get().owner(shard).isEmpty() || !running.containsKey(first.get().owner(shard).getAsInt())) {
                return false;
            }
        }
        return true;
    }

    private void launch(int id) {
        int incarnation = incarnations.merge(id, 1, Integer::sum);
        Shardos node = Shardos.builder()
                .coordinator(election.coordinatorFor(id))
                .transport(network.transportFor(id))
                .shardCount(shardCount)
                .silenceGrace(silenceGrace)
                .secret(SECRET)
                .listener((acquired, released, epoch) -> trace.add(time.now() + " node " + id + "#" + incarnation
                        + " " + epoch.term() + "/" + epoch.version() + " +" + acquired.length + " -" + released.length))
                .loop(new SimLoop(time))
                .random(new Random(time.random().nextLong()))
                .build();
        running.put(id, node);
        node.start();
    }

    private List<SimInvariants.View> views() {
        List<SimInvariants.View> views = new ArrayList<>();
        running.forEach((id, node) -> views.add(new SimInvariants.View(id, incarnations.get(id), node.assignment())));
        return views;
    }
}
