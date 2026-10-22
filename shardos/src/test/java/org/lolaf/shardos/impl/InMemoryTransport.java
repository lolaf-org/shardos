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

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.RequestHandler;
import org.lolaf.shardos.api.Transport;

/**
 * Nodes in one JVM, each a handler in a shared map; a request is answered on the caller's thread.
 */
final class InMemoryTransport implements Transport {

    private final Map<Integer, RequestHandler> network;
    private Node self;

    InMemoryTransport(Map<Integer, RequestHandler> network) {
        this.network = network;
    }

    static Map<Integer, RequestHandler> network() {
        return new ConcurrentHashMap<>();
    }

    @Override
    public void start(Node self, RequestHandler handler) {
        this.self = self;
        network.put(self.id(), handler);
    }

    @Override
    public CompletableFuture<byte[]> request(Node to, byte[] body) {
        RequestHandler handler = network.get(to.id());
        if (handler == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("node " + to.id() + " is not listening"));
        }
        return CompletableFuture.completedFuture(handler.handle(body));
    }

    @Override
    public void close() {
        if (self != null) {
            network.remove(self.id());
        }
    }
}
