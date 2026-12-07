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

import java.util.PriorityQueue;
import java.util.Random;
import java.util.function.BooleanSupplier;

/**
 * One virtual clock for every simulated node, and the queue of what happens next on it. Events due at the same
 * millisecond run in an order drawn from the seed, so a run shuffles its concurrency and still repeats exactly.
 */
final class SimTime {

    private final Random random;
    private final PriorityQueue<Event> queue;
    private long now;
    private long sequence;
    private Runnable afterEach;

    SimTime(long seed) {
        this.random = new Random(seed);
        this.queue = new PriorityQueue<>();
        this.afterEach = () -> {
        };
    }

    long now() {
        return now;
    }

    long nowNanos() {
        return now * 1_000_000;
    }

    Random random() {
        return random;
    }

    void afterEach(Runnable check) {
        this.afterEach = check;
    }

    void at(long delayMillis, Runnable task) {
        queue.add(new Event(now + Math.max(0, delayMillis), random.nextLong(), sequence++, task));
    }

    void run(long millis) {
        long end = now + millis;
        while (!queue.isEmpty() && queue.peek().at <= end) {
            step();
        }
        now = end;
    }

    boolean runUntil(BooleanSupplier condition, long limitMillis) {
        long end = now + limitMillis;
        while (!condition.getAsBoolean()) {
            if (queue.isEmpty() || queue.peek().at > end) {
                now = end;
                return condition.getAsBoolean();
            }
            step();
        }
        return true;
    }

    private void step() {
        Event event = queue.poll();
        now = event.at;
        event.task.run();
        afterEach.run();
    }

    private static final class Event implements Comparable<Event> {
        final long at;
        final long tie;
        final long order;
        final Runnable task;

        Event(long at, long tie, long order, Runnable task) {
            this.at = at;
            this.tie = tie;
            this.order = order;
            this.task = task;
        }

        @Override
        public int compareTo(Event other) {
            int byTime = Long.compare(at, other.at);
            if (byTime != 0) {
                return byTime;
            }
            int byTie = Long.compare(tie, other.tie);
            return byTie != 0 ? byTie : Long.compare(order, other.order);
        }
    }
}
