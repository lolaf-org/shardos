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
package org.lolaf.shardos.primos;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import org.lolaf.primos.Leader;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PeerDownReason;
import org.lolaf.primos.PrimosListener;
import org.lolaf.primos.PrimosNode;
import org.lolaf.shardos.api.Coordinator;
import org.lolaf.shardos.api.CoordinatorListener;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Node;

/**
 * Shardos coordinated by a primos node: its leader assigns, its application nodes own shards, and its heartbeats carry
 * the assignment's version. The witness, which runs no application, is never a member.
 *
 * <p>Build the primos node as usual and hand it here before starting shardos; primos' own lifecycle stays the
 * application's.
 */
public final class PrimosCoordinator implements Coordinator {

    private final PrimosNode node;

    private PrimosCoordinator(PrimosNode node) {
        this.node = Objects.requireNonNull(node, "node");
    }

    public static PrimosCoordinator on(PrimosNode node) {
        return new PrimosCoordinator(node);
    }

    @Override
    public int selfId() {
        return node.config().nodeId();
    }

    /**
     * Each peer with the host it was configured with in primos.
     */
    @Override
    public List<Node> members() {
        List<Node> members = new ArrayList<>();
        members.add(Node.self(selfId()));
        for (Peer peer : node.config().peers()) {
            if (!peer.isWitness()) {
                members.add(Node.remote(peer.id(), peer.host()));
            }
        }
        return members;
    }

    @Override
    public Optional<Epoch> publish() {
        return node.publishChange().map(published -> Epoch.of(published.term(), published.version()));
    }

    @Override
    public OptionalLong leadershipConfirmedNanos() {
        return node.leadershipConfirmedNanos();
    }

    @Override
    public void listen(CoordinatorListener listener) {
        node.addListener(new Adapter(listener));
    }

    static Node toNode(Leader leader) {
        if (leader.isSelf()) {
            return Node.self(leader.id());
        }
        return leader.peer().map(peer -> Node.remote(peer.id(), peer.host()))
                .orElseThrow(() -> new IllegalStateException("leader " + leader.id() + " is not a configured peer"));
    }

    /**
     * primos' events in shardos' terms.
     */
    static final class Adapter implements PrimosListener {

        private final CoordinatorListener listener;

        Adapter(CoordinatorListener listener) {
            this.listener = listener;
        }

        @Override
        public void onLeaderChanged(Optional<Leader> leader, long term) {
            listener.onLeadership(leader.map(PrimosCoordinator::toNode), term);
        }

        @Override
        public void onLeaderVersion(Leader leader, long term, long version) {
            listener.onPublished(toNode(leader), Epoch.of(term, version));
        }

        @Override
        public void onPeerUp(Peer peer) {
            if (!peer.isWitness()) {
                listener.onReachable(peer.id());
            }
        }

        @Override
        public void onPeerDown(Peer peer, PeerDownReason reason) {
            if (peer.isWitness()) {
                return;
            }
            if (reason == PeerDownReason.LEFT) {
                listener.onDeparted(peer.id());
            } else {
                listener.onUnreachable(peer.id());
            }
        }
    }
}
