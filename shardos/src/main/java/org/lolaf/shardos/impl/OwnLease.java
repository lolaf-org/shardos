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

import java.util.concurrent.TimeUnit;

import lombok.RequiredArgsConstructor;
import lombok.Value;

/**
 * This node's lease, from the last renewal the leader answered. Extended on the shardos thread, read on any.
 */
@RequiredArgsConstructor
final class OwnLease {

    private final Loop loop;
    private final Runnable onExpiry;
    private volatile Grant grant;

    /**
     * On this node's clock; {@link Long#MIN_VALUE} before the first grant.
     */
    long expiresAt() {
        Grant held = grant;
        return held == null ? Long.MIN_VALUE : held.expiresAt;
    }

    /**
     * The shards, ascending, the node owned in the epoch it renewed on.
     */
    int[] shards() {
        Grant held = grant;
        return held == null ? Shards.NONE : held.shards;
    }

    /**
     * @param expiresAt on this node's clock
     */
    void extend(long expiresAt, int[] shards) {
        grant = new Grant(expiresAt, shards);
        loop.schedule(onExpiry, TimeUnit.NANOSECONDS.toMillis(Math.max(0, expiresAt - loop.nowNanos())) + 1);
    }

    /**
     * Extends the lease over the same shards, provided it had not run out at {@code at}: a lease that lapsed must be
     * granted afresh.
     */
    void continueIfUnbrokenAt(long at, long expiresAt) {
        Grant unbroken = grant;
        if (unbroken != null && at < unbroken.expiresAt) {
            extend(expiresAt, unbroken.shards);
        }
    }

    @Value
    private static class Grant {
        long expiresAt;
        int[] shards;
    }
}
