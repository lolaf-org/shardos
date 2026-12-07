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
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.http.JdkHttpTransport;

class LeaderOverHttpTest {

    private static final byte[] SECRET = "a-shardos-test-secret".getBytes(StandardCharsets.UTF_8);

    private final JdkHttpTransport serverSide = JdkHttpTransport.builder().bindHost("127.0.0.1").port(0).build();
    private final ScriptedCoordinator coordinator = new ScriptedCoordinator(1, 2);
    private final Shardos leader = Shardos.create(ShardosSettings.builder()
            .coordinator(coordinator).transport(serverSide).shardCount(ShardCount.of(64)).secret(SECRET).build());

    @AfterEach
    void close() {
        leader.close();
    }

    @Test
    void a_follower_fetches_the_signed_assignment_over_real_http() {
        leader.start();
        coordinator.lead(3);
        await().atMost(5, TimeUnit.SECONDS).until(() -> leader.assignment().isPresent());
        JdkHttpTransport followerSide = JdkHttpTransport.builder().port(1, serverSide.boundAddress().getPort()).build();
        Authenticator auth = Authenticator.hmac("HmacSHA256", List.of(SECRET));

        byte[] signed = followerSide.request(Node.remote(1, "127.0.0.1"), auth.sign(Protocol.fetch(2))).join();

        Protocol.Answer answer = Protocol.readAnswer(auth.verify(signed));
        assertThat(answer.kind()).isEqualTo(Protocol.AnswerKind.ASSIGNMENT);
        assertThat(AssignmentCodec.decode(answer.payload())).isEqualTo(leader.assignment().get());
    }
}
