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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;

import lombok.Value;
import org.lolaf.primos.ClusterConfig;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PrimosNode;
import org.lolaf.primos.Timings;
import org.lolaf.primos.store.FileStateStore;
import org.lolaf.primos.transport.Ports;
import org.lolaf.primos.transport.UdpTransport;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.http.JdkHttpTransport;

/**
 * A cluster on the loopback interface, over real sockets: a primos node and a shardos node per member, on free ports,
 * with an election fast enough for a test.
 */
final class LoopbackCluster {

    private static final String LOOPBACK = "127.0.0.1";
    private static final byte[] SECRET = "a-shared-shardos-secret".getBytes(StandardCharsets.UTF_8);
    private static final Timings FAST = Timings.builder()
            .heartbeatInterval(Duration.ofMillis(25))
            .electionTimeoutMin(Duration.ofMillis(150))
            .electionTimeoutMax(Duration.ofMillis(300))
            .probeInterval(Duration.ofMillis(100))
            .build();

    private final String name;
    private final Path stores;
    private final int[] udpPorts;
    private final int[] httpPorts;
    private final Map<Integer, ClusterNode> nodes;

    /**
     * @param stores where each node keeps its term and vote: a restarted node must remember them, or it could vote
     *               twice in one term
     */
    LoopbackCluster(String name, int size, Path stores) {
        this.name = name;
        this.stores = stores;
        this.udpPorts = new int[size];
        this.httpPorts = new int[size];
        this.nodes = new ConcurrentSkipListMap<>();
        for (int i = 0; i < size; i++) {
            udpPorts[i] = Ports.free();
            httpPorts[i] = freeTcpPort();
        }
    }

    /**
     * Starts a node, again if it ran before, from settings that need no coordinator, transport or secret.
     */
    ClusterNode start(int id, ShardosSettings.ShardosSettingsBuilder settings) {
        List<Peer> peers = new ArrayList<>();
        JdkHttpTransport.Builder http = JdkHttpTransport.builder().bindHost(LOOPBACK);
        for (int peer = 1; peer <= udpPorts.length; peer++) {
            http.port(peer, httpPorts[peer - 1]);
            if (peer != id) {
                peers.add(Peer.application(peer, LOOPBACK, udpPorts[peer - 1]));
            }
        }
        SeverableTransport udp = new SeverableTransport(UdpTransport.builder()
                .bindAddress(new InetSocketAddress(LOOPBACK, udpPorts[id - 1]))
                .peers(peers)
                .clusterName(name)
                .get());
        PrimosNode primos = PrimosNode.builder()
                .clusterConfig(ClusterConfig.builder().applicationName(name).nodeId(id).peers(peers).timings(FAST).build())
                .store(() -> new FileStateStore(stores.resolve("node-" + id)))
                .transport(() -> udp)
                .clusterSecret(SECRET)
                .build();
        Shardos shardos = Shardos.create(settings
                .coordinator(PrimosCoordinator.on(primos))
                .transport(http.build())
                .secret(SECRET)
                .build());
        shardos.start();
        primos.start();
        ClusterNode node = new ClusterNode(primos, shardos, udp);
        nodes.put(id, node);
        return node;
    }

    /**
     * The node last started under an id, running or not.
     */
    ClusterNode node(int id) {
        return nodes.get(id);
    }

    Set<Integer> ids() {
        return nodes.keySet();
    }

    Collection<ClusterNode> nodes() {
        return nodes.values();
    }

    void crashAll() {
        nodes.values().forEach(ClusterNode::crash);
    }

    private static int freeTcpPort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException unavailable) {
            throw new UncheckedIOException(unavailable);
        }
    }

    @Value
    static class ClusterNode {

        PrimosNode primos;
        Shardos shardos;
        SeverableTransport udp;

        /**
         * Shardos first, so the node has stopped by the time primos tells the cluster it left.
         */
        void stopCleanly() {
            shardos.close();
            primos.stop();
        }

        void crash() {
            udp.cut();
            shardos.close();
            primos.stop();
        }
    }
}
