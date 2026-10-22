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
package org.lolaf.shardos.api;

import java.util.concurrent.CompletableFuture;

/**
 * The data plane: carries request and answer bytes between two nodes, and nothing else.
 *
 * <p>The bytes are opaque and already signed: shardos defines its messages inside them and verifies whatever comes
 * back, so an implementation needs no TLS and never changes when shardos adds a message. It chooses how to reach a
 * node from its id and host, and owns its timeouts.
 */
public interface Transport extends AutoCloseable {

    /**
     * Starts answering requests sent to this node.
     */
    void start(Node self, RequestHandler handler);

    /**
     * Sends a request and completes with the answer. Must not block the caller: a slow or dead node is a future that
     * completes late or exceptionally.
     */
    CompletableFuture<byte[]> request(Node to, byte[] body);

    @Override
    void close();
}
