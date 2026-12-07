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

import lombok.experimental.UtilityClass;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.ShardCount;

@UtilityClass
class TestAssignments {

    /**
     * Shard 0 to the first owner, shard 1 to the second, and so on; the shards beyond stay unowned.
     */
    static Assignment owned(Epoch epoch, ShardCount shardCount, int... owners) {
        Assignment.Builder builder = Assignment.builder(epoch, shardCount);
        for (int shard = 0; shard < owners.length; shard++) {
            builder.owner(shard, owners[shard]);
        }
        return builder.build();
    }
}
