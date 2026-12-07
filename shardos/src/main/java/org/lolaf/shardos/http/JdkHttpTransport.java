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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.RequestHandler;
import org.lolaf.shardos.api.Transport;
import org.lolaf.shardos.impl.DaemonThreads;

/**
 * Shardos over HTTP, on the JDK's own server and client: {@code POST /shardos} with the signed bytes as the body.
 *
 * <p>A node is reached on the host the coordinator gives and the port configured here, the same on every node unless
 * overridden for one, which is what nodes sharing a host need. No TLS is needed for safety, because every body is
 * signed and verified by shardos; add it in front if the assignment itself must stay private.
 */
@Slf4j
public final class JdkHttpTransport implements Transport {

    static final String PATH = "/shardos";

    private final String bindHost;
    private final int defaultPort;
    private final Map<Integer, Integer> portOverrides;
    private final Duration requestTimeout;
    private final int maxRequestBytes;
    private final int maxAnswerBytes;
    private final ExecutorService clientThreads;
    private final HttpClient client;
    private HttpServer server;
    private ExecutorService serverThreads;

    private JdkHttpTransport(Builder builder) {
        this.bindHost = builder.bindHost;
        this.defaultPort = builder.defaultPort;
        this.portOverrides = Map.copyOf(builder.portOverrides);
        this.requestTimeout = builder.requestTimeout;
        this.maxRequestBytes = builder.maxRequestBytes;
        this.maxAnswerBytes = builder.maxAnswerBytes;
        // The client's own default threads outlive close(): Java 11's HttpClient cannot be closed.
        this.clientThreads = Executors.newCachedThreadPool(DaemonThreads.numbered("shardos-http-client-"));
        this.client = HttpClient.newBuilder()
                .connectTimeout(builder.connectTimeout)
                .executor(clientThreads)
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public synchronized void start(Node self, RequestHandler handler) {
        if (server != null) {
            throw new IllegalStateException("already started");
        }
        try {
            server = HttpServer.create(new InetSocketAddress(bindHost, portOf(self.id())), 0);
        } catch (IOException unbindable) {
            throw new UncheckedIOException("cannot listen on " + bindHost + ":" + portOf(self.id()), unbindable);
        }
        serverThreads = Executors.newFixedThreadPool(2, DaemonThreads.numbered("shardos-http-" + self.id() + "-"));
        server.setExecutor(serverThreads);
        server.createContext(PATH, exchange -> serve(exchange, handler));
        server.start();
        log.info("node {} answers shardos requests on {}", self.id(), server.getAddress());
    }

    /**
     * The address actually listened on, useful when the port was left to the system.
     */
    public synchronized InetSocketAddress boundAddress() {
        if (server == null) {
            throw new IllegalStateException("not started");
        }
        return server.getAddress();
    }

    @Override
    public CompletableFuture<byte[]> request(Node to, byte[] body) {
        URI uri;
        try {
            String host = to.host().orElseThrow(() -> new IllegalArgumentException("node " + to.id() + " has no host"));
            uri = new URI("http", null, host, portOf(to.id()), PATH, null, null);
        } catch (URISyntaxException | IllegalArgumentException unreachable) {
            return CompletableFuture.failedFuture(unreachable);
        }
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(requestTimeout)
                .header("Content-Type", "application/octet-stream")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        return client.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream()).thenApply(response -> {
            if (response.statusCode() != 200) {
                throw new IllegalStateException("node " + to.id() + " answered HTTP " + response.statusCode());
            }
            try {
                byte[] answer = readBounded(response.body(), maxAnswerBytes);
                if (answer == null) {
                    throw new IllegalStateException("node " + to.id() + " answered more than " + maxAnswerBytes + " bytes");
                }
                return answer;
            } catch (IOException unreadable) {
                throw new UncheckedIOException(unreadable);
            }
        });
    }

    @Override
    public synchronized void close() {
        if (server != null) {
            server.stop(0);
            serverThreads.shutdownNow();
            server = null;
        }
        clientThreads.shutdownNow();
    }

    private int portOf(int nodeId) {
        return portOverrides.getOrDefault(nodeId, defaultPort);
    }

    private void serve(HttpExchange exchange, RequestHandler handler) throws IOException {
        try {
            if (!"POST".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            byte[] body = readBounded(exchange.getRequestBody(), maxRequestBytes);
            if (body == null) {
                exchange.sendResponseHeaders(413, -1);
                return;
            }
            byte[] answer = handler.handle(body);
            exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
            exchange.sendResponseHeaders(200, answer.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(answer);
            }
        } finally {
            exchange.close();
        }
    }

    /**
     * The body, or null once it passes the limit: a body is verified only after it is read, so its size is the one
     * thing an unauthenticated sender controls.
     */
    private static byte[] readBounded(InputStream in, int limit) throws IOException {
        try (in) {
            byte[] body = in.readNBytes(limit + 1);
            return body.length > limit ? null : body;
        }
    }

    public static final class Builder {

        private String bindHost;
        private int defaultPort;
        private final Map<Integer, Integer> portOverrides;
        private Duration requestTimeout;
        private Duration connectTimeout;
        private int maxRequestBytes;
        private int maxAnswerBytes;

        private Builder() {
            this.bindHost = "0.0.0.0";
            this.defaultPort = 7421;
            this.portOverrides = new HashMap<>();
            this.requestTimeout = Duration.ofSeconds(5);
            this.connectTimeout = Duration.ofSeconds(2);
            this.maxRequestBytes = 64 * 1024;
            this.maxAnswerBytes = 16 * 1024 * 1024;
        }

        /**
         * The port every node listens on, 7421 by default, one above primos' default election port.
         */
        public Builder port(int port) {
            this.defaultPort = requirePort(port);
            return this;
        }

        /**
         * A different port for one node, for nodes that share a host.
         */
        public Builder port(int nodeId, int port) {
            portOverrides.put(nodeId, requirePort(port));
            return this;
        }

        public Builder bindHost(String bindHost) {
            this.bindHost = Objects.requireNonNull(bindHost, "bindHost");
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requirePositive(requestTimeout, "requestTimeout");
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = requirePositive(connectTimeout, "connectTimeout");
            return this;
        }

        /**
         * The largest request body accepted, 64 KiB by default: requests are small, and only answers carry an
         * assignment.
         */
        public Builder maxRequestBytes(int maxRequestBytes) {
            this.maxRequestBytes = requirePositive(maxRequestBytes, "maxRequestBytes");
            return this;
        }

        /**
         * The largest answer accepted, 16 MiB by default: well above the largest assignment (65,536 shards with 15
         * standbys each is about 2.3 MB), and read in full before its signature can be checked, so it is bounded.
         */
        public Builder maxAnswerBytes(int maxAnswerBytes) {
            this.maxAnswerBytes = requirePositive(maxAnswerBytes, "maxAnswerBytes");
            return this;
        }

        public JdkHttpTransport build() {
            return new JdkHttpTransport(this);
        }

        private static int requirePort(int port) {
            if (port < 0 || port > 65_535) {
                throw new IllegalArgumentException("port must be 0 to 65535, but was " + port);
            }
            return port;
        }

        private static int requirePositive(int bytes, String name) {
            if (bytes < 1) {
                throw new IllegalArgumentException(name + " must be positive, but was " + bytes);
            }
            return bytes;
        }

        private static Duration requirePositive(Duration duration, String name) {
            if (duration.isZero() || duration.isNegative()) {
                throw new IllegalArgumentException(name + " must be positive, but was " + duration);
            }
            return duration;
        }
    }
}
