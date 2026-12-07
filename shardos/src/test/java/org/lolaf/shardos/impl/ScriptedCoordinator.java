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
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;

import org.lolaf.shardos.api.Coordinator;
import org.lolaf.shardos.api.CoordinatorListener;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Node;

/**
 * A coordinator a test drives by hand: it says who leads and counts publications, as an election would.
 */
final class ScriptedCoordinator implements Coordinator {

    private final int self;
    private final List<Node> members;
    private final AtomicLong version;
    private volatile long leadingTerm;
    private volatile boolean refusePublish;
    private volatile CoordinatorListener listener;

    ScriptedCoordinator(int self, int... others) {
        this.self = self;
        this.members = new ArrayList<>();
        this.version = new AtomicLong();
        this.leadingTerm = -1;
        members.add(Node.self(self));
        for (int other : others) {
            members.add(Node.remote(other, "node-" + other));
        }
    }

    @Override
    public int selfId() {
        return self;
    }

    @Override
    public List<Node> nodes() {
        return List.copyOf(members);
    }

    @Override
    public Optional<Epoch> publish() {
        long term = leadingTerm;
        if (term < 0 || refusePublish) {
            return Optional.empty();
        }
        return Optional.of(Epoch.of(term, version.incrementAndGet()));
    }

    @Override
    public OptionalLong leadershipConfirmedNanos() {
        return leadingTerm < 0 ? OptionalLong.empty() : OptionalLong.of(System.nanoTime());
    }

    @Override
    public void listen(CoordinatorListener listener) {
        this.listener = listener;
    }

    void lead(long term) {
        leadingTerm = term;
        version.set(0);
        listener.onLeadership(Optional.of(Node.self(self)), term);
    }

    void follow(int leader, long term) {
        leadingTerm = -1;
        listener.onLeadership(Optional.of(Node.remote(leader, "node-" + leader)), term);
    }

    /**
     * As if the leader's heartbeat had carried a newer version.
     */
    void published(int leader, Epoch epoch) {
        listener.onPublished(Node.remote(leader, "node-" + leader), epoch);
    }

    void departed(int member) {
        listener.onDeparted(member);
    }

    void unreachable(int member) {
        listener.onUnreachable(member);
    }

    void reachable(int member) {
        listener.onReachable(member);
    }

    /**
     * How many times the current leadership published.
     */
    long publications() {
        return version.get();
    }

    void join(int member) {
        members.add(Node.remote(member, "node-" + member));
    }

    /**
     * Leads in the listener's eyes while refusing to publish, as an election that moved on in between would.
     */
    void leadButLoseItBeforePublishing(long term) {
        refusePublish = true;
        leadingTerm = term;
        listener.onLeadership(Optional.of(Node.self(self)), term);
    }
}
