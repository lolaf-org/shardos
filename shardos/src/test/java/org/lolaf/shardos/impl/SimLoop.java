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

/**
 * A node's loop on the shared virtual clock. A stopped loop drops what it is given and what it had scheduled.
 */
final class SimLoop implements Loop {

    private final SimTime time;
    private boolean stopped;
    private java.util.List<Runnable> frozen;

    SimLoop(SimTime time) {
        this.time = time;
    }

    @Override
    public void execute(Runnable task) {
        schedule(task, 0);
    }

    @Override
    public void schedule(Runnable task, long delayMillis) {
        if (!stopped) {
            time.at(delayMillis, () -> {
                if (stopped) {
                    return;
                }
                if (frozen != null) {
                    frozen.add(task);
                } else {
                    task.run();
                }
            });
        }
    }

    /**
     * Stops running anything, as a stop-the-world pause does: what falls due waits for {@link #thaw()}.
     */
    void freeze() {
        if (frozen == null) {
            frozen = new java.util.ArrayList<>();
        }
    }

    /**
     * Runs what fell due while frozen, as a node waking from a pause does, in order and on the clock as it now reads.
     */
    void thaw() {
        java.util.List<Runnable> due = frozen;
        frozen = null;
        if (due != null) {
            // One step, in order: a thread that wakes runs its queue as it was queued.
            schedule(() -> due.forEach(Runnable::run), 0);
        }
    }

    @Override
    public void shutdown() {
        stopped = true;
    }

    @Override
    public long nowNanos() {
        return time.nowNanos();
    }
}
