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

import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The one thread a node's state changes on. An interface so the simulation can run every node on a virtual clock and
 * production on a real one, through the same code.
 *
 * <p>Both methods ignore a task given after {@link #shutdown()}: an event arriving for a stopped node has nothing to do.
 */
interface Loop {

    void execute(Runnable task);

    void schedule(Runnable task, long delayMillis);

    /**
     * Returns once no task is running, unless called from a task, so the caller may then touch the node's state.
     */
    void shutdown();

    /**
     * Monotonic, on {@link System#nanoTime()}'s base, as the coordinator's leadership confirmation is.
     */
    long nowNanos();

    static Loop thread(String name) {
        Thread[] loopThread = new Thread[1];
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            loopThread[0] = thread;
            return thread;
        });
        return new Loop() {
            @Override
            public void execute(Runnable task) {
                try {
                    executor.execute(task);
                } catch (RejectedExecutionException stopped) {
                    // Stopped: see the interface.
                }
            }

            @Override
            public void schedule(Runnable task, long delayMillis) {
                try {
                    executor.schedule(task, delayMillis, TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException stopped) {
                    // Stopped: see the interface.
                }
            }

            @Override
            public void shutdown() {
                executor.shutdownNow();
                if (Thread.currentThread() == loopThread[0]) {
                    return;
                }
                try {
                    executor.awaitTermination(1, TimeUnit.MINUTES);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public long nowNanos() {
                return System.nanoTime();
            }
        };
    }
}
