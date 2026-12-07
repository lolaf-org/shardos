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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.RequestHandler;
import org.lolaf.shardos.api.Transport;

/**
 * The transport between simulated nodes: every request and answer is a delivery at a virtual time, and one that is
 * lost, cut by a partition or sent to a stopped node fails as a timeout would.
 */
final class SimNetwork {

    static final long TIMEOUT_MILLIS = 1_000;

    private final SimTime time;
    private final Map<Integer, RequestHandler> listening;
    private final Set<String> severed;
    private final Set<Integer> deaf;
    private double loss;
    private long maxDelayMillis;

    SimNetwork(SimTime time) {
        this.time = time;
        this.listening = new HashMap<>();
        this.severed = new HashSet<>();
        this.deaf = new HashSet<>();
        this.maxDelayMillis = 20;
    }

    void loss(double probability) {
        this.loss = probability;
    }

    void maxDelay(long millis) {
        this.maxDelayMillis = millis;
    }

    void sever(int a, int b) {
        severed.add(a + "-" + b);
        severed.add(b + "-" + a);
    }

    void heal() {
        severed.clear();
    }

    /**
     * A paused node answers nothing until it wakes.
     */
    void deafen(int id, boolean deafened) {
        if (deafened) {
            deaf.add(id);
        } else {
            deaf.remove(id);
        }
    }

    Transport transportFor(int id) {
        return new Transport() {
            @Override
            public void start(Node self, RequestHandler handler) {
                listening.put(id, handler);
            }

            @Override
            public CompletableFuture<byte[]> request(Node to, byte[] body) {
                CompletableFuture<byte[]> answer = new CompletableFuture<>();
                if (!passes(id, to.id())) {
                    timeOut(answer);
                    return answer;
                }
                time.at(delay(), () -> {
                    RequestHandler handler = listening.get(to.id());
                    if (handler == null || deaf.contains(to.id())) {
                        timeOut(answer);
                        return;
                    }
                    byte[] reply = handler.handle(body);
                    if (!passes(to.id(), id)) {
                        timeOut(answer);
                        return;
                    }
                    time.at(delay(), () -> answer.complete(reply));
                });
                return answer;
            }

            @Override
            public void close() {
                listening.remove(id);
            }
        };
    }

    private boolean passes(int from, int to) {
        return !severed.contains(from + "-" + to) && time.random().nextDouble() >= loss;
    }

    private long delay() {
        return 1 + time.random().nextInt((int) maxDelayMillis);
    }

    private void timeOut(CompletableFuture<byte[]> answer) {
        time.at(TIMEOUT_MILLIS, () -> answer.completeExceptionally(new TimeoutException("simulated timeout")));
    }
}
