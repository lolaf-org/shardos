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
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.lolaf.primos.ClusterConfig;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PrimosNode;
import org.lolaf.primos.store.FileStateStore;
import org.lolaf.primos.transport.UdpTransport;
import org.lolaf.shardos.api.Ownership;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.http.JdkHttpTransport;
import org.lolaf.shardos.primos.PrimosCoordinator;

/**
 * The smallest complete shardos program: three nodes in one process share twelve shards, each node answers who owns a
 * few keys, and when one node leaves its shards move to the other two.
 *
 * <p>Every node is a primos node, which elects the leader, and a shardos node beside it, which the leader tells what
 * it owns. Read {@link #startNode(int)} first: it is the whole of the wiring.
 */
public final class QuickstartExample {

    private static final String LOOPBACK = "127.0.0.1";
    private static final int NODES = 3;
    private static final int FIRST_UDP_PORT = 17420;
    private static final int FIRST_HTTP_PORT = 17520;
    private static final ShardCount SHARDS = ShardCount.of(12);
    private static final byte[] SECRET = "an-example-cluster-secret".getBytes(StandardCharsets.UTF_8);
    private static final List<String> KEYS = List.of("order-1", "order-2", "order-3", "order-4", "order-5");

    private final Path stores;
    private final Map<Integer, PrimosNode> primos = new TreeMap<>();
    private final Map<Integer, Shardos> shardos = new TreeMap<>();

    private QuickstartExample(Path stores) {
        this.stores = stores;
    }

    public static void main(String[] args) throws IOException {
        QuickstartExample example = new QuickstartExample(Files.createTempDirectory("shardos-quickstart"));
        try {
            example.run();
        } finally {
            example.stopAll();
        }
    }

    private void run() {
        for (int id = 1; id <= NODES; id++) {
            startNode(id);
        }
        await("every shard has an owner", () -> agreed() && ownedTogether() == SHARDS.value());
        printOwnership();

        System.out.println("\nnode 3 leaves");
        stopNode(3);
        await("nodes 1 and 2 own every shard", () -> agreed() && ownedTogether() == SHARDS.value());
        printOwnership();
    }

    private void startNode(int id) {
        List<Peer> peers = new ArrayList<>();
        JdkHttpTransport.Builder http = JdkHttpTransport.builder().bindHost(LOOPBACK);
        for (int member = 1; member <= NODES; member++) {
            http.port(member, FIRST_HTTP_PORT + member);
            if (member != id) {
                peers.add(Peer.application(member, LOOPBACK, FIRST_UDP_PORT + member));
            }
        }

        PrimosNode election = PrimosNode.builder()
                .clusterConfig(ClusterConfig.builder()
                        .applicationName("quickstart")
                        .nodeId(id)
                        .peers(peers)
                        .build())
                .clusterSecret(SECRET)
                .store(() -> new FileStateStore(stores.resolve("node-" + id)))
                .transport(UdpTransport.builder()
                        .bindAddress(new InetSocketAddress(LOOPBACK, FIRST_UDP_PORT + id))
                        .peers(peers))
                .build();

        Shardos node = Shardos.create(ShardosSettings.builder()
                .coordinator(PrimosCoordinator.on(election))
                .transport(http.build())
                .shardCount(SHARDS)
                .secret(SECRET)
                .listener((acquired, released, epoch) -> System.out.printf("node %d under %s: +%s -%s%n",
                        id, epoch, Arrays.toString(acquired), Arrays.toString(released)))
                .build());

        node.start();
        election.start();
        primos.put(id, election);
        shardos.put(id, node);
    }

    private void stopNode(int id) {
        shardos.remove(id).close();
        primos.remove(id).close();
    }

    private void stopAll() {
        new ArrayList<>(shardos.keySet()).forEach(this::stopNode);
    }

    private void printOwnership() {
        shardos.forEach((id, node) -> System.out.printf("node %d owns shards %s%n", id,
                Arrays.toString(node.ownedShards())));
        Shardos asked = shardos.get(1);
        for (String key : KEYS) {
            Ownership ownership = asked.ownership(key).orElseThrow();
            System.out.printf("%s is shard %2d, owned by node %d under %s%n", key, ownership.shard(),
                    ownership.owner().getAsInt(), ownership.epoch());
        }
    }

    private boolean agreed() {
        return shardos.values().stream().map(Shardos::epoch).distinct().count() == 1
                && shardos.values().iterator().next().epoch().isPresent();
    }

    private int ownedTogether() {
        return shardos.values().stream().mapToInt(node -> node.ownedShards().length).sum();
    }

    private static void await(String what, BooleanSupplier done) {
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
