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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lolaf.primos.ClusterConfig;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PrimosNode;
import org.lolaf.primos.Timings;
import org.lolaf.primos.store.FileStateStore;
import org.lolaf.primos.transport.Ports;
import org.lolaf.primos.transport.UdpTransport;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.http.JdkHttpTransport;

/**
 * A configured member that is never seen up must not keep its shards: primos reports it down once it misses its
 * first probes, or once it says it is leaving, and its shards move like any silent member's.
 */
class AbsentMemberTest {

    private static final String LOOPBACK = "127.0.0.1";
    private static final byte[] SECRET = "a-shared-shardos-secret".getBytes(StandardCharsets.UTF_8);
    private static final int SHARDS = 12;
    private static final Duration GRACE = Duration.ofSeconds(3);
    private static final Timings FAST = Timings.builder()
            .heartbeatInterval(Duration.ofMillis(25))
            .electionTimeoutMin(Duration.ofMillis(150))
            .electionTimeoutMax(Duration.ofMillis(300))
            .probeInterval(Duration.ofMillis(100))
            .build();

    private final int[] udpPorts = {Ports.free(), Ports.free(), Ports.free()};
    private final int[] httpPorts = {freeTcpPort(), freeTcpPort(), freeTcpPort()};
    private final Map<Integer, PrimosNode> primos = new TreeMap<>();
    private final Map<Integer, Shardos> shardos = new TreeMap<>();

    @TempDir
    Path stores;

    @AfterEach
    void stop() {
        shardos.values().forEach(Shardos::close);
        primos.values().forEach(PrimosNode::stop);
    }

    @Test
    void a_member_that_never_starts_has_its_shards_moved_after_the_grace() {
        start(1);
        start(2);

        await().atMost(GRACE.multipliedBy(10)).until(() -> owned(1) + owned(2) == SHARDS);
    }

    @Test
    void a_member_that_leaves_before_it_is_seen_has_its_shards_moved_at_once() {
        start(1);
        start(2);
        start(3);
        shardos.remove(3).close();
        primos.remove(3).stop();

        await().atMost(GRACE).until(() -> owned(1) + owned(2) == SHARDS);
        assertThat(shardos.get(1).assignment().orElseThrow().members()).hasSize(2);
    }

    private int owned(int id) {
        return shardos.get(id).ownedShards().length;
    }

    private void start(int id) {
        List<Peer> peers = new ArrayList<>();
        JdkHttpTransport.Builder http = JdkHttpTransport.builder().bindHost(LOOPBACK);
        for (int member = 1; member <= udpPorts.length; member++) {
            http.port(member, httpPorts[member - 1]);
            if (member != id) {
                peers.add(Peer.application(member, LOOPBACK, udpPorts[member - 1]));
            }
        }
        PrimosNode election = PrimosNode.builder()
                .clusterConfig(ClusterConfig.builder().applicationName("absent").nodeId(id).peers(peers)
                        .timings(FAST).build())
                .store(() -> new FileStateStore(stores.resolve("node-" + id)))
                .transport(UdpTransport.builder()
                        .bindAddress(new InetSocketAddress(LOOPBACK, udpPorts[id - 1]))
                        .peers(peers))
                .clusterSecret(SECRET)
                .build();
        Shardos node = Shardos.create(ShardosSettings.builder()
                .coordinator(PrimosCoordinator.on(election))
                .transport(http.build())
                .shardCount(ShardCount.of(SHARDS))
                .silenceGrace(GRACE)
                .secret(SECRET)
                .build());
        node.start();
        election.start();
        primos.put(id, election);
        shardos.put(id, node);
    }

    private static int freeTcpPort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
