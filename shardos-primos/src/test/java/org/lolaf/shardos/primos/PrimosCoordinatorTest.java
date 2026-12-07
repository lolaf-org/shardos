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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.lolaf.primos.ClusterConfig;
import org.lolaf.primos.Leader;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PeerDownReason;
import org.lolaf.primos.PrimosNode;
import org.lolaf.primos.store.MemoryStateStore;
import org.lolaf.primos.transport.UdpTransport;
import org.lolaf.shardos.api.CoordinatorListener;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Node;

class PrimosCoordinatorTest {

    private final List<String> events = new CopyOnWriteArrayList<>();
    private PrimosNode node;

    @AfterEach
    void stop() {
        if (node != null) {
            node.stop();
        }
    }

    @Test
    void the_members_are_the_application_nodes_with_their_primos_hosts_and_never_the_witness() {
        node = node(ClusterConfig.builder().applicationName("orders").nodeId(1)
                .peer(Peer.application(2, "node-b", 7420))
                .peer(Peer.application(3, "10.0.0.3", 7420))
                .witness(Peer.witness(9, "referee", 7420))
                .build());

        assertThat(PrimosCoordinator.on(node).nodes())
                .containsExactly(Node.self(1), Node.remote(2, "node-b"), Node.remote(3, "10.0.0.3"));
        assertThat(PrimosCoordinator.on(node).nodes().get(0).host()).as("this node has none").isEmpty();
    }

    @Test
    void a_single_node_cluster_leads_publishes_and_hears_its_own_publication() {
        node = node(ClusterConfig.builder().applicationName("orders").nodeId(1).build());
        PrimosCoordinator coordinator = PrimosCoordinator.on(node);
        coordinator.listen(recorder());
        node.start();
        await().atMost(10, TimeUnit.SECONDS).until(() -> events.stream().anyMatch(e -> e.startsWith("leader self")));

        Epoch published = coordinator.publish().orElseThrow(AssertionError::new);
        await().atMost(5, TimeUnit.SECONDS).until(() -> coordinator.leadershipConfirmedNanos().isPresent());
        assertThat(System.nanoTime() - coordinator.leadershipConfirmedNanos().getAsLong())
                .as("a single node confirms itself, on System.nanoTime's base").isBetween(0L, 1_000_000_000L);

        assertThat(published.version()).isEqualTo(1);
        await().atMost(5, TimeUnit.SECONDS)
                .until(() -> events.contains("published self " + published.term() + "/1"));
    }

    @Test
    void a_departure_and_a_silence_are_reported_apart_and_the_witness_never() {
        PrimosCoordinator.PrimosEvents adapter = new PrimosCoordinator.PrimosEvents(recorder());
        Peer peer = Peer.application(2, "node-b", 7420);

        adapter.onPeerDown(peer, PeerDownReason.LEFT);
        adapter.onPeerDown(peer, PeerDownReason.UNREACHABLE);
        adapter.onPeerUp(peer);
        adapter.onPeerDown(Peer.witness(9, "referee", 7420), PeerDownReason.UNREACHABLE);
        adapter.onLeaderChanged(Optional.of(Leader.at(peer)), 5);
        adapter.onLeaderChanged(Optional.empty(), 6);

        assertThat(events).containsExactly("departed 2", "unreachable 2", "reachable 2",
                "leader node 2 at node-b in 5", "leader none in 6");
    }

    private static PrimosNode node(ClusterConfig config) {
        return PrimosNode.builder()
                .clusterConfig(config)
                .store(MemoryStateStore::new)
                .transport(UdpTransport.builder().bindAddress(new InetSocketAddress("127.0.0.1", 0)).peers(config.allPeers()))
                .build();
    }

    private CoordinatorListener recorder() {
        return new CoordinatorListener() {
            @Override
            public void onLeadership(Optional<Node> leader, long term) {
                events.add("leader " + leader.map(n -> n.isSelf() ? "self" : "node " + n.id() + " at " + n.host().get())
                        .orElse("none") + " in " + term);
            }

            @Override
            public void onPublished(Node leader, Epoch epoch) {
                events.add("published " + (leader.isSelf() ? "self" : "node " + leader.id()) + " "
                        + epoch.term() + "/" + epoch.version());
            }

            @Override
            public void onDeparted(int nodeId) {
                events.add("departed " + nodeId);
            }

            @Override
            public void onUnreachable(int nodeId) {
                events.add("unreachable " + nodeId);
            }

            @Override
            public void onReachable(int nodeId) {
                events.add("reachable " + nodeId);
            }
        };
    }
}
