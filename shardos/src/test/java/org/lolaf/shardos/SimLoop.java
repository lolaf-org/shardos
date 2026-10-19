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
package org.lolaf.shardos;

/**
 * A node's loop on the shared virtual clock. A stopped loop drops what it is given and what it had scheduled.
 */
final class SimLoop implements Loop {

    private final SimTime time;
    private boolean stopped;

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
                if (!stopped) {
                    task.run();
                }
            });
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
