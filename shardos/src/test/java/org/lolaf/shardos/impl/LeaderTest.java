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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.RequestHandler;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;

class LeaderTest {

    private static final byte[] SECRET = "a-shardos-test-secret".getBytes(StandardCharsets.UTF_8);

    private final Map<Integer, RequestHandler> network = InMemoryTransport.network();
    private final ScriptedCoordinator coordinator = new ScriptedCoordinator(1, 2, 3);
    private final Authenticator auth = Authenticator.hmac("HmacSHA256", List.of(SECRET));
    private final InMemoryTransport client = new InMemoryTransport(network);
    private final Shardos shardos = Shardos.create(ShardosSettings.builder()
            .coordinator(coordinator)
            .transport(new InMemoryTransport(network))
            .shardCount(ShardCount.of(12))
            .secret(SECRET)
            .build());

    @AfterEach
    void close() {
        shardos.close();
    }

    @Test
    void a_new_leader_assigns_every_shard_and_serves_it_signed() {
        shardos.start();
        coordinator.lead(4);
        await().atMost(5, TimeUnit.SECONDS).until(() -> shardos.assignment().isPresent());

        Protocol.Answer answer = ask(Protocol.fetch(2));

        assertThat(answer.kind()).isEqualTo(Protocol.AnswerKind.ASSIGNMENT);
        Assignment fetched = AssignmentCodec.decode(answer.payload());
        assertThat(fetched.epoch()).as("the epoch the election published it under").isEqualTo(Epoch.of(4, 1));
        assertThat(fetched).isEqualTo(shardos.assignment().get());
        for (int node : new int[] {1, 2, 3}) {
            assertThat(fetched.ownedBy(node)).as("node %s", node).hasSize(4);
        }
    }

    @Test
    void a_node_that_does_not_lead_says_so_rather_than_serving() {
        shardos.start();
        coordinator.follow(2, 4);

        await().atMost(5, TimeUnit.SECONDS).until(() -> ask(Protocol.fetch(3)).kind() == Protocol.AnswerKind.NOT_LEADER);
        assertThat(ask(Protocol.hello(3, 99)).kind()).isEqualTo(Protocol.AnswerKind.NOT_LEADER);
    }

    @Test
    void a_leader_that_loses_leadership_stops_serving_its_assignment() {
        shardos.start();
        coordinator.lead(4);
        await().atMost(5, TimeUnit.SECONDS).until(() -> ask(Protocol.fetch(2)).kind() == Protocol.AnswerKind.ASSIGNMENT);

        coordinator.follow(3, 5);

        await().atMost(5, TimeUnit.SECONDS).until(() -> ask(Protocol.fetch(2)).kind() == Protocol.AnswerKind.NOT_LEADER);
    }

    @Test
    void leadership_lost_before_publishing_serves_nothing() {
        shardos.start();
        coordinator.leadButLoseItBeforePublishing(4);

        await().atMost(5, TimeUnit.SECONDS).until(() -> ask(Protocol.fetch(2)).kind() == Protocol.AnswerKind.NOT_LEADER);
        assertThat(shardos.assignment()).isEmpty();
    }

    @Test
    void a_request_signed_with_another_secret_is_refused() {
        shardos.start();
        coordinator.lead(4);
        await().atMost(5, TimeUnit.SECONDS).until(() -> shardos.assignment().isPresent());
        Authenticator stranger = Authenticator.hmac("HmacSHA256", List.of("not-the-secret".getBytes(StandardCharsets.UTF_8)));

        byte[] answer = client.request(Node.remote(1, "node-1"), stranger.sign(Protocol.fetch(2))).join();

        assertThat(Protocol.readAnswer(auth.verify(answer)).kind()).isEqualTo(Protocol.AnswerKind.REFUSED);
    }

    @Test
    void a_hello_opens_a_session_and_echoes_its_nonce() {
        shardos.start();
        coordinator.lead(4);
        await().atMost(5, TimeUnit.SECONDS).until(() -> shardos.assignment().isPresent());

        Protocol.Answer first = ask(Protocol.hello(2, 1234));
        Protocol.Answer second = ask(Protocol.hello(2, 5678));

        assertThat(first.kind()).isEqualTo(Protocol.AnswerKind.SESSION);
        assertThat(first.nonce()).isEqualTo(1234);
        assertThat(second.nonce()).isEqualTo(5678);
        assertThat(second.session()).as("a second HELLO opens a new session").isNotEqualTo(first.session());
    }

    @Test
    void a_builder_without_a_secret_or_an_explicit_choice_is_refused() {
        assertThatThrownBy(() -> Shardos.create(ShardosSettings.builder()
                        .coordinator(coordinator).transport(client).shardCount(ShardCount.of(4)).build()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unauthenticated");
    }

    private Protocol.Answer ask(byte[] request) {
        byte[] answer = client.request(Node.remote(1, "node-1"), auth.sign(request)).join();
        return Protocol.readAnswer(auth.verify(answer));
    }
}
