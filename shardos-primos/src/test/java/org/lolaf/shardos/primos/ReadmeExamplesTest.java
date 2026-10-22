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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lolaf.primos.ClusterConfig;
import org.lolaf.primos.Peer;
import org.lolaf.primos.PrimosNode;
import org.lolaf.primos.store.FileStateStore;
import org.lolaf.primos.transport.UdpTransport;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Coordinator;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Ownership;
import org.lolaf.shardos.api.Placement;
import org.lolaf.shardos.api.ReleaseConfirmation;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.api.Transport;
import org.lolaf.shardos.http.JdkHttpTransport;

/**
 * The examples in README.md and docs/, compiled and run, so an API change that makes them wrong breaks the build
 * instead of misleading the next reader.
 */
class ReadmeExamplesTest {

    private static final byte[] SECRET = "a-shared-cluster-secret".getBytes(StandardCharsets.UTF_8);
    private static final Epoch EPOCH = Epoch.of(1, 0);

    @TempDir
    Path directory;

    @Test
    void the_getting_started_node_owns_every_shard_of_a_one_node_cluster() {
        List<Peer> peers = List.of();
        PrimosNode primos = PrimosNode.builder()
                .clusterConfig(ClusterConfig.builder()
                        .applicationName("orders")
                        .nodeId(1)
                        .peers(peers)
                        .build())
                .clusterSecret(SECRET)
                .store(() -> new FileStateStore(directory))
                .transport(UdpTransport.builder()
                        .bindAddress(new InetSocketAddress("127.0.0.1", 0))
                        .peers(peers))
                .build();
        Set<Integer> working = ConcurrentHashMap.newKeySet();
        Shardos shardos = Shardos.create(ShardosSettings.builder()
                .coordinator(PrimosCoordinator.on(primos))
                .transport(JdkHttpTransport.builder().bindHost("127.0.0.1").port(0).build())
                .shardCount(ShardCount.of(256))
                .secret(SECRET)
                .listener((acquired, released, epoch) -> {
                    Arrays.stream(released).forEach(working::remove);
                    Arrays.stream(acquired).forEach(working::add);
                })
                .build());

        try {
            shardos.start();
            primos.start();
            await().atMost(10, TimeUnit.SECONDS).until(() -> shardos.owns("order-42"));

            Optional<Ownership> ownership = shardos.ownership("order-42");
            assertThat(ownership.map(Ownership::isMine)).contains(true);
            assertThat(ownership.get().epoch()).isEqualTo(shardos.epoch().orElseThrow());
            assertThat(shardos.owner("order-42")).hasValue(1);
            assertThat(shardos.ownedShards()).hasSize(256);
            await().atMost(10, TimeUnit.SECONDS).until(() -> working.size() == 256);
        } finally {
            shardos.close();
            primos.close();
        }
        assertThat(working).as("closing tells the listener every shard is released").isEmpty();
    }

    @Test
    void the_settings_defaults_are_those_getting_started_lists() {
        ShardosSettings settings = required().secret(SECRET).build();

        assertThat(settings.weight()).isEqualTo(1);
        assertThat(settings.zone()).isEqualTo("default").isEqualTo(Member.DEFAULT_ZONE);
        assertThat(settings.handover()).isEqualTo(Handover.FENCED);
        assertThat(settings.leaseDuration()).isEqualTo(Duration.ofSeconds(10));
        assertThat(settings.leaseDrift()).isEqualTo(0.01);
        assertThat(settings.releaseConfirmation()).isEqualTo(ReleaseConfirmation.AUTOMATIC);
        assertThat(settings.silenceGrace()).isEqualTo(Duration.ofSeconds(30));
        assertThat(settings.secretAlgorithm()).isEqualTo("HmacSHA256");
    }

    @Test
    void a_rotation_lists_the_new_secret_first_and_settings_without_a_secret_are_refused() {
        byte[] newSecret = "the-new-cluster-secret".getBytes(StandardCharsets.UTF_8);
        ShardosSettings rotating = required()
                .secret(newSecret)
                .secret(SECRET)
                .build();
        assertThat(rotating.secrets()).containsExactly(newSecret, SECRET);
        Shardos.create(rotating).close();

        assertThatThrownBy(() -> Shardos.create(required().build()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unauthenticated");
        Shardos.create(required().unauthenticated(true).build()).close();
    }

    @Test
    void the_shard_count_is_one_to_65536() {
        assertThat(ShardCount.of(65_536).value()).isEqualTo(ShardCount.MAX);
        assertThatThrownBy(() -> ShardCount.of(65_537)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardCount.of(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void the_transport_example_builds() {
        JdkHttpTransport transport = JdkHttpTransport.builder()
                .port(7421)
                .port(3, 7431)
                .bindHost("10.0.0.1")
                .build();

        assertThat(transport).isNotNull();
    }

    @Test
    void shares_follow_weight() {
        Assignment placed = Placement.spread().place(EPOCH, ShardCount.of(1024),
                List.of(Member.of(1, 2, "eu-west"), Member.of(2), Member.of(3)), Optional.empty());

        assertThat(placed.ownedBy(1)).hasSize(512);
        assertThat(placed.ownedBy(2)).hasSize(256);
        assertThat(placed.ownedBy(3)).hasSize(256);
    }

    @Test
    void a_node_joining_three_takes_a_quarter_and_nothing_else_moves() {
        ShardCount shards = ShardCount.of(1200);
        Assignment three = Placement.spread().place(EPOCH, shards,
                List.of(Member.of(1), Member.of(2), Member.of(3)), Optional.empty());
        Assignment four = Placement.spread().place(EPOCH, shards,
                List.of(Member.of(1), Member.of(2), Member.of(3), Member.of(4)), Optional.of(three));

        int[] moved = IntStream.range(0, shards.value())
                .filter(shard -> !three.owner(shard).equals(four.owner(shard)))
                .toArray();
        assertThat(moved).hasSize(300);
        assertThat(Arrays.stream(moved).allMatch(shard -> four.owner(shard).getAsInt() == 4)).isTrue();
    }

    @Test
    void the_placement_example_prefers_zones_and_puts_standbys_elsewhere() {
        Placement placement = Placement.affinity(shard -> shard < 512 ? "eu-west" : "us-east").withStandbys(1);
        Assignment placed = placement.place(EPOCH, ShardCount.of(1024),
                List.of(Member.of(1, 2, "eu-west"), Member.of(2, 1, "eu-west"), Member.of(3, 1, "us-east")),
                Optional.empty());

        for (int shard = 0; shard < 1024; shard++) {
            int owner = placed.owner(shard).getAsInt();
            assertThat(owner == 3).as("shard %s", shard).isEqualTo(shard >= 512);
            assertThat(placed.standbys(shard)).hasSize(1).doesNotContain(owner);
        }
        assertThat(placed.ownedBy(1).length).as("shared by weight within the zone").isBetween(341, 342);
        assertThat(placed.standbys(600)[0]).as("another zone than the owner").isIn(1, 2);
    }

    @Test
    void weight_zero_drains_a_node_of_shards_and_standbys() {
        List<Member> members = List.of(Member.of(1), Member.of(2), Member.of(3, 0, Member.DEFAULT_ZONE));
        Assignment placed = Placement.spread().withStandbys(1).place(EPOCH, ShardCount.of(256), members, Optional.empty());

        assertThat(placed.ownedBy(3)).isEmpty();
        assertThat(IntStream.range(0, 256).flatMap(shard -> Arrays.stream(placed.standbys(shard)))).doesNotContain(3);
    }

    private static ShardosSettings.ShardosSettingsBuilder required() {
        return ShardosSettings.builder()
                .coordinator(mock(Coordinator.class))
                .transport(mock(Transport.class))
                .shardCount(ShardCount.of(256));
    }
}
