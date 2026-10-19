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
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lolaf.primos.ClusterConfig;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PrimosNode;
import org.lolaf.primos.Role;
import org.lolaf.primos.Timings;
import org.lolaf.primos.store.FileStateStore;
import org.lolaf.primos.transport.Ports;
import org.lolaf.primos.transport.UdpTransport;
import org.lolaf.shardos.Handover;
import org.lolaf.shardos.ShardCount;
import org.lolaf.shardos.Shardos;
import org.lolaf.shardos.http.JdkHttpTransport;

/**
 * Three nodes on real sockets, primos electing over UDP and shardos fetching and renewing over HTTP, with the
 * acknowledged handover: what the simulation models of primos, checked against primos itself. A monitor thread looks
 * for a shard two applications work on at once for the whole of every test; each application takes a while to drain a
 * shard it is told to release, which is the window an early grant would fall into.
 */
class ShardosOverPrimosTest {

    private static final String LOOPBACK = "127.0.0.1";
    private static final byte[] SECRET = "a-shared-shardos-secret".getBytes();
    private static final int SHARDS = 64;
    private static final Duration LEASE = Duration.ofSeconds(2);
    private static final Duration GRACE = Duration.ofSeconds(2);
    private static final long DRAIN_MILLIS = 100;
    private static final Timings FAST = Timings.builder()
            .heartbeatInterval(Duration.ofMillis(25))
            .electionTimeoutMin(Duration.ofMillis(150))
            .electionTimeoutMax(Duration.ofMillis(300))
            .probeInterval(Duration.ofMillis(100))
            .build();

    private final Map<Integer, Member> members = new ConcurrentSkipListMap<>();
    private final List<String> overlaps = new CopyOnWriteArrayList<>();
    private final int[] udpPorts = {Ports.free(), Ports.free(), Ports.free()};
    private final int[] httpPorts = {freeTcpPort(), freeTcpPort(), freeTcpPort()};
    // A restarted node must remember its term and vote, or it could vote twice in one term.
    @TempDir
    Path stores;
    private volatile boolean watching = true;
    private Thread monitor;

    @BeforeEach
    void start() {
        for (int id = 1; id <= 3; id++) {
            members.put(id, member(id));
        }
        monitor = new Thread(this::watchForOverlaps, "overlap-monitor");
        monitor.setDaemon(true);
        monitor.start();
        await().atMost(15, TimeUnit.SECONDS).until(() -> everyShardActedOnOnce(members.keySet()));
    }

    @AfterEach
    void stop() throws InterruptedException {
        watching = false;
        monitor.join();
        members.values().forEach(Member::crash);
        assertThat(overlaps).as("no shard acted on by two nodes at once").isEmpty();
    }

    @Test
    void three_nodes_act_on_every_shard_exactly_once() {
        assertThat(everyShardActedOnOnce(members.keySet())).isTrue();
    }

    @Test
    void a_leader_that_stops_cleanly_has_its_shards_moved_within_a_second() {
        int leader = leader();
        List<Integer> survivors = without(leader);

        long stoppedAt = System.nanoTime();
        members.get(leader).stopCleanly();

        await().atMost(1, TimeUnit.SECONDS).until(() -> everyShardActedOnOnce(survivors));
        assertThat(Duration.ofNanos(System.nanoTime() - stoppedAt)).isLessThan(LEASE);
    }

    /**
     * The twin of the clean stop: a crash is noticed only by silence, so its shards wait out the probe timeout and the
     * grace, while every other node keeps working throughout, through the election included.
     */
    @Test
    void a_leader_crash_stops_no_survivor_and_its_shards_wait_for_the_grace() {
        int leader = leader();
        List<Integer> survivors = without(leader);
        int before = acting(survivors);

        long crashedAt = System.nanoTime();
        members.get(leader).crash();

        long waitAtLeast = GRACE.toNanos();
        while (System.nanoTime() - crashedAt < waitAtLeast) {
            assertThat(acting(survivors)).as("survivors' shards, %sms after the crash",
                    (System.nanoTime() - crashedAt) / 1_000_000).isEqualTo(before);
        }
        await().atMost(LEASE.multipliedBy(3)).until(() -> everyShardActedOnOnce(survivors));
    }

    /**
     * Zones split the shards by zone weight: two nodes in "a", one in "b". Doubling the lone node's weight gives its
     * zone half, which only a declaration that crossed the wire can do.
     */
    @Test
    void a_declaration_made_at_runtime_reaches_the_leader_over_the_wire() {
        members.get(3).shardos.declare(2, zone(3));

        await().atMost(LEASE.multipliedBy(2)).until(() -> everyShardActedOnOnce(members.keySet())
                && members.get(3).shardos.ownedShards().length == SHARDS / 2);
        assertThat(members.get(1).shardos.assignment().get().members()).extracting(member -> member.zone())
                .containsExactly("a", "a", "b");
    }

    /**
     * The one test in which shards move between two running nodes, through releases the overlap monitor watches.
     */
    @Test
    void a_follower_that_rejoins_takes_its_share_back_through_releases() {
        int follower = without(leader()).get(0);
        members.get(follower).stopCleanly();
        await().atMost(LEASE).until(() -> everyShardActedOnOnce(without(follower)));

        members.put(follower, member(follower));

        await().atMost(LEASE.multipliedBy(3)).until(() -> everyShardActedOnOnce(members.keySet())
                && members.get(follower).shardos.ownedShards().length >= SHARDS / 3);
    }

    private Member member(int id) {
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
                .clusterName("shardos-test")
                .get());
        PrimosNode primos = PrimosNode.builder()
                .clusterConfig(ClusterConfig.builder().applicationName("shardos-test").nodeId(id).peers(peers)
                        .timings(FAST).build())
                .store(() -> new FileStateStore(stores.resolve("node-" + id)))
                .transport(() -> udp)
                .clusterSecret(SECRET)
                .build();
        Set<Integer> working = ConcurrentHashMap.newKeySet();
        Shardos shardos = Shardos.builder()
                .listener((acquired, released, epoch) -> {
                    Arrays.stream(acquired).forEach(working::add);
                    if (released.length > 0) {
                        sleep(DRAIN_MILLIS);
                        Arrays.stream(released).forEach(working::remove);
                    }
                })
                .coordinator(PrimosCoordinator.on(primos))
                .transport(http.build())
                .shardCount(ShardCount.of(SHARDS))
                .handover(Handover.ACKNOWLEDGED)
                .leaseDuration(LEASE)
                .silenceGrace(GRACE)
                .declare(1, zone(id))
                .secret(SECRET)
                .build();
        shardos.start();
        primos.start();
        return new Member(primos, shardos, udp, working);
    }

    private void watchForOverlaps() {
        while (watching) {
            int[] actedOnBy = new int[SHARDS];
            for (Map.Entry<Integer, Member> member : members.entrySet()) {
                for (int shard : member.getValue().working) {
                    if (actedOnBy[shard] != 0) {
                        overlaps.add("shard " + shard + " by node " + actedOnBy[shard] + " and node " + member.getKey());
                    }
                    actedOnBy[shard] = member.getKey();
                }
            }
            Thread.onSpinWait();
        }
    }

    private boolean everyShardActedOnOnce(Iterable<Integer> ids) {
        int[] count = new int[SHARDS];
        for (int id : ids) {
            for (int shard : members.get(id).shardos.ownedShards()) {
                count[shard]++;
            }
        }
        return Arrays.stream(count).allMatch(times -> times == 1);
    }

    private int acting(List<Integer> ids) {
        return ids.stream().mapToInt(id -> members.get(id).shardos.ownedShards().length).sum();
    }

    private int leader() {
        await().atMost(5, TimeUnit.SECONDS)
                .until(() -> members.values().stream().filter(m -> m.primos.role() == Role.LEADER).count() == 1);
        return members.entrySet().stream().filter(m -> m.getValue().primos.role() == Role.LEADER)
                .findFirst().orElseThrow(AssertionError::new).getKey();
    }

    private List<Integer> without(int id) {
        List<Integer> others = new ArrayList<>(members.keySet());
        others.remove(Integer.valueOf(id));
        return others;
    }

    private static String zone(int id) {
        return id == 3 ? "b" : "a";
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static int freeTcpPort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static final class Member {
        final PrimosNode primos;
        final Shardos shardos;
        final SeverableTransport udp;
        final Set<Integer> working;

        Member(PrimosNode primos, Shardos shardos, SeverableTransport udp, Set<Integer> working) {
            this.primos = primos;
            this.shardos = shardos;
            this.udp = udp;
            this.working = working;
        }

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
