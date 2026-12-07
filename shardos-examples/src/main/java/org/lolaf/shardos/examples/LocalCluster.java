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
package org.lolaf.shardos.examples;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import org.lolaf.primos.ClusterConfig;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PrimosNode;
import org.lolaf.primos.store.FileStateStore;
import org.lolaf.primos.transport.UdpTransport;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.http.JdkHttpTransport;
import org.lolaf.shardos.primos.PrimosCoordinator;

/**
 * The wiring every example after the quickstart shares, as the quickstart spells it out: a primos node and a shardos
 * node per member, on the loopback interface, node {@code n} on UDP port {@code 17420 + n} and HTTP port
 * {@code 17520 + n}.
 */
final class LocalCluster implements AutoCloseable {

    private static final String LOOPBACK = "127.0.0.1";
    private static final int FIRST_UDP_PORT = 17420;
    private static final int FIRST_HTTP_PORT = 17520;
    private static final byte[] SECRET = "an-example-cluster-secret".getBytes(StandardCharsets.UTF_8);

    private final String name;
    private final int size;
    private final Path stores;
    private final Map<Integer, PrimosNode> primos;
    private final Map<Integer, Shardos> shardos;

    LocalCluster(String name, int size) {
        this.name = name;
        this.size = size;
        this.primos = new TreeMap<>();
        this.shardos = new TreeMap<>();
        try {
            this.stores = Files.createTempDirectory(name);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Creates a node, not yet started, from settings that need no coordinator, transport or secret: the cluster adds
     * those.
     */
    Shardos add(int id, ShardosSettings.ShardosSettingsBuilder settings) {
        List<Peer> peers = new ArrayList<>();
        JdkHttpTransport.Builder http = JdkHttpTransport.builder().bindHost(LOOPBACK);
        for (int member = 1; member <= size; member++) {
            http.port(member, FIRST_HTTP_PORT + member);
            if (member != id) {
                peers.add(Peer.application(member, LOOPBACK, FIRST_UDP_PORT + member));
            }
        }
        Path store = stores.resolve("node-" + id);
        PrimosNode election = PrimosNode.builder()
                .clusterConfig(ClusterConfig.builder()
                        .applicationName(name)
                        .nodeId(id)
                        .peers(peers)
                        .build())
                .clusterSecret(SECRET)
                .store(() -> new FileStateStore(store))
                .transport(UdpTransport.builder()
                        .bindAddress(new InetSocketAddress(LOOPBACK, FIRST_UDP_PORT + id))
                        .peers(peers))
                .build();
        Shardos node = Shardos.create(settings
                .coordinator(PrimosCoordinator.on(election))
                .transport(http.build())
                .secret(SECRET)
                .build());
        primos.put(id, election);
        shardos.put(id, node);
        return node;
    }

    /**
     * Starts every node added, shardos before primos so that it hears the first leader.
     */
    void start() {
        for (int id : shardos.keySet()) {
            shardos.get(id).start();
            primos.get(id).start();
        }
    }

    Shardos node(int id) {
        return shardos.get(id);
    }

    /**
     * Stops a node cleanly: shardos first, so it owns nothing by the time primos tells the cluster it left.
     */
    void stop(int id) {
        shardos.remove(id).close();
        primos.remove(id).close();
    }

    @Override
    public void close() {
        new ArrayList<>(shardos.keySet()).forEach(this::stop);
        try (Stream<Path> files = Files.walk(stores)) {
            files.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static void await(String what, BooleanSupplier done) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("gave up waiting until " + what);
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted waiting until " + what, e);
            }
        }
    }
}
