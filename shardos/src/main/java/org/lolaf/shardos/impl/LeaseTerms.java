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

import lombok.Value;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.ShardosSettings;

/**
 * Whether this node's handover has leases, and how long they last here: the length in force is the leader's, which
 * its assignment carries.
 */
@Value
class LeaseTerms {

    boolean leased;
    /**
     * Zero without leases.
     */
    long millis;
    double drift;

    static LeaseTerms of(ShardosSettings settings) {
        boolean leased = settings.handover() == Handover.ACKNOWLEDGED;
        return new LeaseTerms(leased, leased ? settings.leaseDuration().toMillis() : 0, settings.leaseDrift());
    }

    /**
     * The lease as the leader counts it: longer by the drift, so that it never outlives a faster clock's.
     */
    long driftedMillis() {
        return (long) (millis * (1 + drift));
    }

    long driftedNanos() {
        return (long) (TimeUnit.MILLISECONDS.toNanos(millis) * (1 + drift));
    }

    long renewalMillis() {
        return Math.max(1, millis / 3);
    }

    /**
     * @param current the assignment in force, or null before the first
     */
    long nanosUnder(Assignment current) {
        return TimeUnit.MILLISECONDS.toNanos(current == null ? millis : current.leaseMillis());
    }
}
