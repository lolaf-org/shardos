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

import java.nio.charset.StandardCharsets;
import java.util.stream.IntStream;

import lombok.Value;

/**
 * How many shards a cluster has, fixed for its whole life: changing it would move almost every key at once.
 */
@Value
public class ShardCount {

    /**
     * The largest shard count, so a shard id fits the assignment's 16-bit fields with room for nothing else.
     */
    public static final int MAX = 65_536;

    int value;

    private ShardCount(int value) {
        if (value < 1 || value > MAX) {
            throw new IllegalArgumentException("shard count must be 1 to " + MAX + ", but was " + value);
        }
        this.value = value;
    }

    public static ShardCount of(int value) {
        return new ShardCount(value);
    }

    /**
     * The shard a key belongs to. Murmur3 with seed 0, read unsigned, modulo the count: every node computes the same
     * answer, and a modulo is enough because the count never changes.
     */
    public int shardOf(byte[] key) {
        return (int) (Integer.toUnsignedLong(Murmur3.hash32(key, 0, key.length, 0)) % value);
    }

    /**
     * The shard a key belongs to, hashing its UTF-8 bytes.
     */
    public int shardOf(String key) {
        return shardOf(key.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Every shard, in ascending order.
     */
    public IntStream shards() {
        return IntStream.range(0, value);
    }

    /**
     * @throws IllegalArgumentException when the shard is outside this count
     */
    public void requireShard(int shard) {
        if (shard < 0 || shard >= value) {
            throw new IllegalArgumentException("shard must be 0 to " + (value - 1) + ", but was " + shard);
        }
    }
}
