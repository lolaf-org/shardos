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

import lombok.Value;

/**
 * Names one assignment: the leader's term and the version it published in it. Compared term first, because the
 * version restarts with every term.
 *
 * <p>Carry it with everything done on a shard, so a backend that sees a higher epoch can refuse a stale owner.
 */
@Value
public class Epoch implements Comparable<Epoch> {

    long term;
    long version;

    private Epoch(long term, long version) {
        if (term < 0 || version < 0) {
            throw new IllegalArgumentException("term and version must not be negative, but were " + term + " and " + version);
        }
        this.term = term;
        this.version = version;
    }

    public static Epoch of(long term, long version) {
        return new Epoch(term, version);
    }

    @Override
    public int compareTo(Epoch other) {
        int byTerm = Long.compare(term, other.term);
        return byTerm != 0 ? byTerm : Long.compare(version, other.version);
    }

    public boolean isAfter(Epoch other) {
        return compareTo(other) > 0;
    }
}
