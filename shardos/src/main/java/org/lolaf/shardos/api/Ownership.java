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

import java.util.OptionalInt;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.Value;

/**
 * Who owns one shard, and in which epoch, read from a single assignment: checking ownership and then reading the
 * epoch separately could pair an answer from one assignment with the epoch of the next.
 */
@Value
public class Ownership {

    int shard;
    @Getter(AccessLevel.NONE)
    int owner;
    @Getter(AccessLevel.NONE)
    boolean mine;
    Epoch epoch;

    /**
     * Empty while nobody owns the shard.
     */
    public OptionalInt owner() {
        return owner == Assignment.NOBODY ? OptionalInt.empty() : OptionalInt.of(owner);
    }

    /**
     * Whether this node owns the shard. Act on it carrying {@link #epoch()}, never on this answer alone.
     */
    public boolean isMine() {
        return mine;
    }
}
