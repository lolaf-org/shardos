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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Consumer;

import org.lolaf.shardos.api.Coordinator;
import org.lolaf.shardos.api.CoordinatorListener;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Node;

/**
 * A coordinator with the guarantees primos gives, modelled rather than run: one leader per term; versions counted per
 * term from 1, version 0 never reported; every publication reaching every live node after a heartbeat's delay; a node
 * joining late told who leads and the latest version; a crash noticed after a probe timeout and a clean stop at once.
 *
 * <p>Partitions cut the transport only: the election here never splits, which is primos' job and tested there.
 */
final class SimElection {

    static final long HEARTBEAT_MAX_MILLIS = 50;
    static final long ELECTION_MILLIS = 600;
    static final long ELECTION_TIMEOUT_MIN_MILLIS = 300;
    static final long PROBE_TIMEOUT_MILLIS = 3_000;
    static final int LATE_MAX_MILLIS = 1_000;

    private final SimTime time;
    private final List<Integer> ids;
    private final Map<Integer, CoordinatorListener> listeners;
    private final Set<Integer> live;
    private final Map<Integer, List<Consumer<CoordinatorListener>>> held;
    private final Map<Integer, Long> confirmationFrozenAt;
    private final Set<Integer> silenced;
    private long term;
    private int leader;
    private long version;

    SimElection(SimTime time, List<Integer> ids) {
        this.time = time;
        this.ids = List.copyOf(ids);
        this.listeners = new HashMap<>();
        this.live = new HashSet<>();
        this.held = new HashMap<>();
        this.confirmationFrozenAt = new HashMap<>();
        this.silenced = new HashSet<>();
        this.leader = -1;
    }

    Coordinator coordinatorFor(int id) {
        return new Coordinator() {
            @Override
            public int selfId() {
                return id;
            }

            @Override
            public List<Node> nodes() {
                List<Node> members = new ArrayList<>();
                for (int member : ids) {
                    members.add(node(member, id));
                }
                return members;
            }

            @Override
            public Optional<Epoch> publish() {
                return SimElection.this.publish(id);
            }

            @Override
            public OptionalLong leadershipConfirmedNanos() {
                return SimElection.this.confirmed(id);
            }

            @Override
            public void listen(CoordinatorListener listener) {
                join(id, listener);
            }
        };
    }

    int leader() {
        return leader;
    }

    long term() {
        return term;
    }

    void elect(int id) {
        if (leader >= 0 && leader != id && live.contains(leader)) {
            // What primos guarantees of a leader replaced while still running: its quorum stopped answering it at
            // least an election timeout before its successor was elected.
            confirmationFrozenAt.put(leader, time.nowNanos() - ELECTION_TIMEOUT_MIN_MILLIS * 1_000_000);
        }
        confirmationFrozenAt.remove(id);
        term++;
        leader = id;
        version = 0;
        long electedIn = term;
        for (int node : List.copyOf(live)) {
            deliver(node, listener -> listener.onLeadership(Optional.of(node(id, node)), electedIn));
        }
    }

    void crash(int id) {
        leave(id);
        for (int node : List.copyOf(live)) {
            // Primos measures reachability by probes, so a node back before the probe timeout is never reported down.
            time.at(PROBE_TIMEOUT_MILLIS, () -> {
                if (!live.contains(id)) {
                    tell(node, listener -> listener.onUnreachable(id));
                }
            });
        }
        if (leader == id) {
            leader = -1;
            time.at(ELECTION_MILLIS, this::electAnyone);
        }
    }

    /**
     * The election stops hearing a node that is still running, as a long pause or a cut network looks: its peers
     * notice after the probe timeout, and if it led, a successor is elected.
     */
    void silence(int id) {
        silenced.add(id);
        for (int node : List.copyOf(live)) {
            if (node != id) {
                time.at(PROBE_TIMEOUT_MILLIS, () -> {
                    if (silenced.contains(id)) {
                        tell(node, listener -> listener.onUnreachable(id));
                    }
                });
            }
        }
        if (leader == id) {
            time.at(ELECTION_MILLIS, () -> {
                List<Integer> candidates = candidates();
                if (!candidates.isEmpty() && leader == id) {
                    elect(candidates.get(time.random().nextInt(candidates.size())));
                }
            });
        }
    }

    /**
     * The election hears the node again.
     */
    void unsilence(int id) {
        silenced.remove(id);
        for (int node : List.copyOf(live)) {
            if (node != id) {
                deliver(node, listener -> listener.onReachable(id));
            }
        }
        if (leader < 0) {
            time.at(ELECTION_MILLIS, this::electAnyone);
        }
    }

    void stop(int id) {
        leave(id);
        for (int node : List.copyOf(live)) {
            // Primos reports a departure only while the peer is still down; one back already is reported up instead.
            deliver(node, listener -> {
                if (!live.contains(id)) {
                    listener.onDeparted(id);
                }
            });
        }
        if (leader == id) {
            leader = -1;
            time.at(HEARTBEAT_MAX_MILLIS, this::electAnyone);
        }
    }

    /**
     * A node starting, or starting again: it hears who leads and the latest version, and the others hear it is back.
     */
    private void join(int id, CoordinatorListener listener) {
        listeners.put(id, listener);
        live.add(id);
        if (leader >= 0) {
            long knownTerm = term;
            int knownLeader = leader;
            deliver(id, l -> l.onLeadership(Optional.of(node(knownLeader, id)), knownTerm));
            if (version >= 1) {
                Epoch latest = Epoch.of(term, version);
                deliver(id, l -> l.onPublished(node(knownLeader, id), latest));
            }
        }
        for (int node : List.copyOf(live)) {
            if (node != id) {
                deliver(node, l -> l.onReachable(id));
            }
        }
    }

    private void leave(int id) {
        live.remove(id);
        listeners.remove(id);
    }

    private void electAnyone() {
        List<Integer> candidates = candidates();
        if (leader < 0 && !candidates.isEmpty()) {
            elect(candidates.get(time.random().nextInt(candidates.size())));
        }
    }

    /**
     * A silenced node cannot win an election: nobody hears its vote requests, as with a real pause.
     */
    private List<Integer> candidates() {
        List<Integer> candidates = new ArrayList<>(live);
        candidates.removeAll(silenced);
        candidates.sort(null);
        return candidates;
    }

    private OptionalLong confirmed(int id) {
        Long frozen = confirmationFrozenAt.get(id);
        if (frozen != null) {
            return OptionalLong.of(frozen);
        }
        return id == leader && live.contains(id) ? OptionalLong.of(time.nowNanos()) : OptionalLong.empty();
    }

    /**
     * The leader's quorum stops answering it, yet it still leads: the moment between losing a quorum and stepping
     * down, held open.
     */
    void quorumQuiet(int id) {
        confirmationFrozenAt.put(id, time.nowNanos());
    }

    void quorumHeard(int id) {
        confirmationFrozenAt.remove(id);
    }

    private Optional<Epoch> publish(int id) {
        if (id != leader || !live.contains(id)) {
            return Optional.empty();
        }
        Epoch epoch = Epoch.of(term, ++version);
        for (int node : List.copyOf(live)) {
            deliver(node, listener -> listener.onPublished(node(id, node), epoch));
        }
        return Optional.of(epoch);
    }

    /**
     * Mostly within a heartbeat, but one delivery in twenty is late by up to a second: datagrams are reordered, and a
     * late announcement from a leader already replaced is exactly what a follower must not act on.
     */
    private void deliver(int node, Consumer<CoordinatorListener> event) {
        long delay = time.random().nextInt(20) == 0
                ? HEARTBEAT_MAX_MILLIS + time.random().nextInt(LATE_MAX_MILLIS)
                : 1 + time.random().nextInt((int) HEARTBEAT_MAX_MILLIS);
        time.at(delay, () -> tell(node, event));
    }

    /**
     * Keeps every event for a node until {@link #releaseNewestFirst}, as a node cut off from the election would.
     */
    void hold(int node) {
        held.putIfAbsent(node, new ArrayList<>());
    }

    /**
     * Delivers what was held, newest first: the reordering under which a stale announcement arrives last.
     */
    void releaseNewestFirst(int node) {
        List<Consumer<CoordinatorListener>> events = held.remove(node);
        for (int i = events.size() - 1; i >= 0; i--) {
            Consumer<CoordinatorListener> event = events.get(i);
            time.at(events.size() - i, () -> tell(node, event));
        }
    }

    private void tell(int node, Consumer<CoordinatorListener> event) {
        List<Consumer<CoordinatorListener>> holding = held.get(node);
        if (holding != null) {
            holding.add(event);
            return;
        }
        CoordinatorListener listener = listeners.get(node);
        if (listener != null && live.contains(node)) {
            event.accept(listener);
        }
    }

    private static Node node(int id, int viewer) {
        return id == viewer ? Node.self(id) : Node.remote(id, "sim-" + id);
    }
}
