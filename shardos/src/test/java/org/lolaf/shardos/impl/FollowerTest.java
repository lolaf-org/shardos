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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.RequestHandler;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;

class FollowerTest {

    private static final byte[] SECRET = "a-shardos-test-secret".getBytes(StandardCharsets.UTF_8);
    private static final Authenticator AUTH = Authenticator.hmacSha256(SECRET);
    private static final ShardCount SHARDS = ShardCount.of(8);

    private final Map<Integer, RequestHandler> network = InMemoryTransport.network();
    private final List<String> changes = new CopyOnWriteArrayList<>();
    private final ScriptedCoordinator coordinator = new ScriptedCoordinator(2, 1, 3);
    private final AtomicInteger fetches = new AtomicInteger();
    private final Shardos follower = Shardos.create(ShardosSettings.builder()
            .coordinator(coordinator)
            .transport(new InMemoryTransport(network))
            .shardCount(SHARDS)
            .secret(SECRET)
            .listener((acquired, released, epoch) -> changes.add(epoch.term() + "/" + epoch.version()
                    + " +" + java.util.Arrays.toString(acquired) + " -" + java.util.Arrays.toString(released)))
            .build());

    @AfterEach
    void close() {
        follower.close();
    }

    @Test
    void a_publication_is_fetched_applied_and_reported() {
        Assignment assignment = assignment(Epoch.of(5, 1), 2, 2, 1, 3, 2, 1, 3, 3);
        leaderAnswers(() -> answer(assignment));
        follower.start();

        coordinator.published(1, Epoch.of(5, 1));

        await().atMost(5, TimeUnit.SECONDS).until(() -> follower.epoch().isPresent());
        assertThat(follower.ownedShards()).containsExactly(0, 1, 4);
        assertThat(follower.owns(0)).isTrue();
        assertThat(follower.owns(2)).isFalse();
        assertThat(changes).containsExactly("5/1 +[0, 1, 4] -[]");
    }

    @Test
    void a_publication_not_yet_stored_is_fetched_again_until_it_is() {
        Assignment assignment = assignment(Epoch.of(5, 2), 2, 2, 2, 2, 1, 1, 1, 1);
        Assignment older = assignment(Epoch.of(5, 1), 1, 1, 1, 1, 1, 1, 1, 1);
        ConcurrentLinkedQueue<byte[]> script = new ConcurrentLinkedQueue<>(List.of(
                bare(Protocol.Kind.NONE_YET), answer(older), bare(Protocol.Kind.REFUSED)));
        leaderAnswers(() -> script.isEmpty() ? answer(assignment) : script.poll());
        follower.start();

        coordinator.published(1, Epoch.of(5, 2));

        await().atMost(5, TimeUnit.SECONDS).until(() -> follower.epoch().isPresent());
        assertThat(follower.epoch()).hasValue(Epoch.of(5, 2));
        assertThat(fetches.get()).isEqualTo(4);
        assertThat(changes).as("the older assignment it was served on the way is never applied")
                .containsExactly("5/2 +[0, 1, 2, 3] -[]");
    }

    @Test
    void an_assignment_from_another_term_than_the_one_published_is_never_applied() {
        leaderAnswers(() -> answer(assignment(Epoch.of(4, 9), 2, 2, 2, 2, 2, 2, 2, 2)));
        follower.start();

        coordinator.published(1, Epoch.of(5, 1));

        await().atMost(5, TimeUnit.SECONDS).until(() -> fetches.get() >= 3);
        assertThat(follower.assignment()).isEmpty();
    }

    @Test
    void an_answer_signed_with_another_secret_is_never_applied() {
        Authenticator impostor = Authenticator.hmacSha256("not-the-secret".getBytes(StandardCharsets.UTF_8));
        leaderAnswers(() -> impostor.sign(Protocol.assignment(AssignmentCodec.encode(
                assignment(Epoch.of(5, 1), 2, 2, 2, 2, 2, 2, 2, 2)))));
        follower.start();

        coordinator.published(1, Epoch.of(5, 1));

        await().atMost(5, TimeUnit.SECONDS).until(() -> fetches.get() >= 3);
        assertThat(follower.assignment()).isEmpty();
    }

    @Test
    void an_assignment_published_under_another_handover_is_refused() throws InterruptedException {
        leaderAnswers(() -> answer(Assignment.builder(Epoch.of(5, 1), SHARDS)
                .handover(Handover.ACKNOWLEDGED, 10_000).owner(0, 2).build()));
        follower.start();

        coordinator.published(1, Epoch.of(5, 1));
        await().atMost(5, TimeUnit.SECONDS).until(() -> fetches.get() == 1);
        Thread.sleep(300);

        assertThat(follower.assignment()).as("mixing two handovers would break both").isEmpty();
        assertThat(fetches.get()).as("asking again cannot change the leader's mode").isEqualTo(1);
    }

    @Test
    void a_node_that_no_longer_leads_is_not_asked_again() throws InterruptedException {
        leaderAnswers(() -> bare(Protocol.Kind.NOT_LEADER));
        follower.start();

        coordinator.published(1, Epoch.of(5, 1));

        await().atMost(5, TimeUnit.SECONDS).until(() -> fetches.get() == 1);
        Thread.sleep(500);
        assertThat(fetches.get()).as("the next leader publishes; asking this one again is pointless").isEqualTo(1);
    }

    @Test
    void a_newer_publication_supersedes_one_still_being_fetched() {
        Assignment newer = assignment(Epoch.of(6, 1), 2, 2, 2, 2, 2, 2, 2, 2);
        AtomicInteger asked = new AtomicInteger();
        leaderAnswers(() -> asked.incrementAndGet() < 3 ? bare(Protocol.Kind.NONE_YET) : answer(newer));
        follower.start();

        coordinator.published(1, Epoch.of(5, 1));
        coordinator.published(1, Epoch.of(6, 1));

        await().atMost(5, TimeUnit.SECONDS).until(() -> follower.epoch().isPresent());
        assertThat(follower.epoch()).hasValue(Epoch.of(6, 1));
        assertThat(changes).hasSize(1);
    }

    @Test
    void a_rebalance_reports_what_moved() {
        ScriptedCoordinator leading = new ScriptedCoordinator(1, 2);
        Shardos real = Shardos.create(ShardosSettings.builder().coordinator(leading).transport(new InMemoryTransport(network))
                .shardCount(SHARDS).secret(SECRET).build());
        real.start();
        follower.start();
        leading.lead(5);
        await().atMost(5, TimeUnit.SECONDS).until(() -> real.epoch().isPresent());
        coordinator.published(1, real.epoch().get());
        await().atMost(5, TimeUnit.SECONDS).until(() -> follower.epoch().isPresent());
        int[] before = follower.ownedShards();

        leading.join(3);
        leading.lead(6);
        await().atMost(5, TimeUnit.SECONDS).until(() -> real.epoch().get().term() == 6);
        coordinator.published(1, real.epoch().get());
        await().atMost(5, TimeUnit.SECONDS).until(() -> follower.epoch().get().term() == 6);

        assertThat(before).hasSize(4);
        assertThat(follower.ownedShards()).as("a third member takes its share").hasSize(3);
        assertThat(changes.get(1)).startsWith("6/1 +[] -[");
        real.close();
    }

    private void leaderAnswers(Supplier<byte[]> answers) {
        network.put(1, body -> {
            fetches.incrementAndGet();
            return answers.get();
        });
    }

    private static Assignment assignment(Epoch epoch, int... owners) {
        Assignment.Builder builder = Assignment.builder(epoch, SHARDS);
        for (int shard = 0; shard < owners.length; shard++) {
            builder.owner(shard, owners[shard]);
        }
        return builder.build();
    }

    private static byte[] answer(Assignment assignment) {
        return AUTH.sign(Protocol.assignment(AssignmentCodec.encode(assignment)));
    }

    private static byte[] bare(Protocol.Kind kind) {
        return AUTH.sign(Protocol.bare(kind));
    }
}
