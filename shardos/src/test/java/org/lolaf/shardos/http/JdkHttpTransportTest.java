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
package org.lolaf.shardos.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.RequestHandler;

class JdkHttpTransportTest {

    private final List<JdkHttpTransport> started = new ArrayList<>();

    @AfterEach
    void close() {
        started.forEach(JdkHttpTransport::close);
    }

    @Test
    void a_request_reaches_the_other_node_and_its_answer_comes_back() throws Exception {
        int port = serve(1, body -> ("answer to " + new String(body, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8));
        JdkHttpTransport client = client(1, port);

        byte[] answer = client.request(node(1), "hello".getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);

        assertThat(new String(answer, StandardCharsets.UTF_8)).isEqualTo("answer to hello");
    }

    @Test
    void a_large_answer_arrives_whole() throws Exception {
        byte[] large = new byte[3 * 1024 * 1024];
        for (int i = 0; i < large.length; i++) {
            large[i] = (byte) i;
        }
        int port = serve(1, body -> large);

        assertThat(client(1, port).request(node(1), new byte[1]).get(10, TimeUnit.SECONDS)).isEqualTo(large);
    }

    @Test
    void request_returns_before_the_answer_exists() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        int port = serve(1, body -> {
            await(release);
            return new byte[] {7};
        });

        CompletableFuture<byte[]> pending = client(1, port).request(node(1), new byte[1]);

        assertThat(pending).as("the caller's thread is never held by a slow node").isNotDone();
        release.countDown();
        assertThat(pending.get(5, TimeUnit.SECONDS)).containsExactly(7);
    }

    @Test
    void a_node_nobody_listens_for_fails_the_future_instead_of_blocking() {
        int unused = serve(9, body -> body);
        started.get(0).close();

        CompletableFuture<byte[]> failed = client(9, unused).request(node(9), new byte[1]);

        assertThatThrownBy(() -> failed.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
    }

    @Test
    void a_node_slower_than_the_timeout_fails_the_future() {
        CountDownLatch never = new CountDownLatch(1);
        int port = serve(1, body -> {
            await(never);
            return body;
        });
        JdkHttpTransport impatient = JdkHttpTransport.builder().port(1, port).requestTimeout(Duration.ofMillis(300)).build();
        started.add(impatient);

        assertThatThrownBy(() -> impatient.request(node(1), new byte[1]).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);
        never.countDown();
    }

    @Test
    void an_oversized_request_is_refused_before_the_handler_sees_it() {
        List<byte[]> seen = new ArrayList<>();
        JdkHttpTransport server = JdkHttpTransport.builder().bindHost("127.0.0.1").port(0).maxRequestBytes(10).build();
        started.add(server);
        server.start(Node.self(1), body -> {
            seen.add(body);
            return body;
        });

        assertThatThrownBy(() -> client(1, server.boundAddress().getPort()).request(node(1), new byte[11]).get(5, TimeUnit.SECONDS))
                .hasMessageContaining("HTTP 413");
        assertThat(seen).isEmpty();
    }

    @Test
    void an_oversized_answer_is_refused_before_anyone_reads_it() {
        int port = serve(1, body -> new byte[100]);
        JdkHttpTransport small = JdkHttpTransport.builder().port(1, port).maxAnswerBytes(99).build();
        started.add(small);

        assertThatThrownBy(() -> small.request(node(1), new byte[1]).get(5, TimeUnit.SECONDS))
                .hasMessageContaining("more than 99 bytes");
    }

    @Test
    void anything_but_a_post_is_refused() throws Exception {
        int port = serve(1, body -> body);

        HttpURLConnection get = (HttpURLConnection) new URL("http://127.0.0.1:" + port + JdkHttpTransport.PATH).openConnection();

        assertThat(get.getResponseCode()).isEqualTo(405);
    }

    @Test
    void a_node_without_a_host_cannot_be_reached() {
        JdkHttpTransport client = JdkHttpTransport.builder().build();

        assertThat(client.request(Node.self(1), new byte[1])).isCompletedExceptionally();
    }

    private int serve(int id, RequestHandler handler) {
        JdkHttpTransport server = JdkHttpTransport.builder().bindHost("127.0.0.1").port(0).build();
        started.add(server);
        server.start(Node.self(id), handler);
        return server.boundAddress().getPort();
    }

    private JdkHttpTransport client(int id, int port) {
        JdkHttpTransport client = JdkHttpTransport.builder().port(id, port).build();
        started.add(client);
        return client;
    }

    private static Node node(int id) {
        return Node.remote(id, "127.0.0.1");
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
