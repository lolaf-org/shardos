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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class ShardCountTest {

    @Test
    void a_count_outside_one_to_the_maximum_is_refused() {
        assertThatThrownBy(() -> ShardCount.of(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ShardCount.of(ShardCount.MAX + 1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(ShardCount.of(1).value()).isEqualTo(1);
        assertThat(ShardCount.of(ShardCount.MAX).value()).isEqualTo(ShardCount.MAX);
    }

    @Test
    void a_key_maps_to_the_same_shard_forever() {
        // Pinned: murmur3("orders-42") is 0xc41fc022, so shard 34 of 1024 and 138 of 1000. A change here moves every key
        // of every running cluster, which is never a refactoring.
        assertThat(ShardCount.of(1024).shardOf("orders-42")).isEqualTo(34);
        assertThat(ShardCount.of(1000).shardOf("orders-42")).isEqualTo(138);
    }

    @Test
    void the_hash_is_read_unsigned_so_no_key_maps_below_zero() {
        ShardCount count = ShardCount.of(7);
        for (int i = 0; i < 10_000; i++) {
            assertThat(count.shardOf("key-" + i)).isBetween(0, 6);
        }
    }

    @Test
    void keys_spread_evenly() {
        ShardCount count = ShardCount.of(64);
        int keys = 640_000;
        int[] perShard = new int[count.value()];
        for (int i = 0; i < keys; i++) {
            perShard[count.shardOf("customer-" + i)]++;
        }

        int expected = keys / count.value();
        for (int shard = 0; shard < perShard.length; shard++) {
            assertThat(perShard[shard]).as("shard %s", shard).isBetween(expected * 95 / 100, expected * 105 / 100);
        }
    }
}
