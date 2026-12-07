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

import java.util.Arrays;

import lombok.experimental.UtilityClass;

/**
 * Sets of shards as ascending arrays, which is how an assignment hands them out.
 */
@UtilityClass
class Shards {

    static final int[] NONE = new int[0];

    static boolean contains(int[] ascending, int shard) {
        return Arrays.binarySearch(ascending, shard) >= 0;
    }

    static int[] both(int[] shards, int[] ascending) {
        return Arrays.stream(shards).filter(shard -> contains(ascending, shard)).toArray();
    }

    static int[] without(int[] shards, int[] ascending) {
        return Arrays.stream(shards).filter(shard -> !contains(ascending, shard)).toArray();
    }
}
