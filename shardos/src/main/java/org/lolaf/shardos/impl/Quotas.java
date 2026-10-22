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

import java.util.List;

import lombok.experimental.UtilityClass;
import org.lolaf.shardos.api.Member;

/**
 * Splits shards among members by weight, the remainder going to the largest fractions and ties to the lowest id, so
 * every leader computes the same shares from the same members.
 */
@UtilityClass
class Quotas {

    /**
     * @param members sorted by id, every weight positive
     */
    static int[] of(int shards, List<Member> members) {
        int[] quotas = new int[members.size()];
        if (members.isEmpty()) {
            return quotas;
        }
        long totalWeight = 0;
        for (Member member : members) {
            totalWeight += member.weight();
        }
        long[] remainders = new long[members.size()];
        int given = 0;
        for (int i = 0; i < members.size(); i++) {
            long exact = (long) shards * members.get(i).weight();
            quotas[i] = (int) (exact / totalWeight);
            remainders[i] = exact % totalWeight;
            given += quotas[i];
        }
        for (int left = shards - given; left > 0; left--) {
            int largest = 0;
            for (int i = 1; i < remainders.length; i++) {
                if (remainders[i] > remainders[largest]) {
                    largest = i;
                }
            }
            quotas[largest]++;
            remainders[largest] = -1;
        }
        return quotas;
    }
}
