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

    private final PrimosNode primos;

    private PrimosCoordinator(PrimosNode primos) {
        this.primos = Objects.requireNonNull(primos, "primos");
    }

    public static PrimosCoordinator on(PrimosNode primos) {
        return new PrimosCoordinator(primos);
    }

    @Override
    public int selfId() {
        return primos.config().nodeId();
    }

    /**
     * Each peer with the host it was configured with in primos.
     */
    @Override
    public List<Node> nodes() {
        List<Node> nodes = new ArrayList<>();
        nodes.add(Node.self(selfId()));
        for (Peer peer : primos.config().peers()) {
            if (!peer.isWitness()) {
                nodes.add(toNode(peer));
            }
        }
        return nodes;
    }

    @Override
    public Optional<Epoch> publish() {
        return primos.publishChange().map(published -> Epoch.of(published.term(), published.version()));
    }

    @Override
    public OptionalLong leadershipConfirmedNanos() {
        return primos.leadershipConfirmedNanos();
    }

    @Override
    public void listen(CoordinatorListener listener) {
        primos.addListener(new PrimosEvents(listener));
    }

    static Node toNode(Leader leader) {
        if (leader.isSelf()) {
            return Node.self(leader.id());
        }
        return leader.peer().map(PrimosCoordinator::toNode)
                .orElseThrow(() -> new IllegalStateException("leader " + leader.id() + " is not a configured peer"));
    }

    private static Node toNode(Peer peer) {
        return Node.remote(peer.id(), peer.host());
    }

    /**
     * primos' events in shardos' terms.
     */
    static final class PrimosEvents implements PrimosListener {

        private final CoordinatorListener listener;

        PrimosEvents(CoordinatorListener listener) {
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
