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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import lombok.RequiredArgsConstructor;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Placement;
import org.lolaf.shardos.api.ShardCount;

/**
 * Spread and affinity are one algorithm: affinity runs it once per preferred zone over that zone's members, and spread
 * is affinity with no preferences.
 */
@RequiredArgsConstructor
public final class AffinityPlacement implements Placement {

    private final IntFunction<String> preferredZone;

    @Override
    public Assignment place(Epoch epoch, ShardCount shardCount, Collection<Member> members,
                            Optional<Assignment> previous) {
        List<Member> eligible = eligible(members);
        int shards = shardCount.value();
        int[] previousOwners = previousOwners(shardCount, previous);
        Set<String> zones = eligible.stream().map(Member::zone).collect(Collectors.toSet());

        Map<String, List<Integer>> byZone = new TreeMap<>();
        List<Integer> anywhere = new ArrayList<>();
        for (int shard = 0; shard < shards; shard++) {
            String zone = preferredZone.apply(shard);
            if (zone != null && zones.contains(zone)) {
                byZone.computeIfAbsent(zone, z -> new ArrayList<>()).add(shard);
            } else {
                anywhere.add(shard);
            }
        }

        int[] owners = new int[shards];
        Arrays.fill(owners, Assignment.NOBODY);
        byZone.forEach((zone, group) -> allocate(group, inZone(eligible, zone), previousOwners, owners));
        allocate(anywhere, eligible, previousOwners, owners);

        Assignment.Builder builder = Assignment.builder(epoch, shardCount);
        for (int shard = 0; shard < shards; shard++) {
            if (owners[shard] != Assignment.NOBODY) {
                builder.owner(shard, owners[shard]);
            }
        }
        return builder.build();
    }

    /**
     * Each previous owner keeps its lowest shards up to its quota; every other shard goes to the member furthest below
     * its quota. The quotas sum to the shard count, so every share ends exactly on its quota and only the shards a
     * quota forces off a member move.
     */
    private static void allocate(List<Integer> shards, List<Member> candidates, int[] previousOwners, int[] owners) {
        if (candidates.isEmpty()) {
            return;
        }
        int[] quotas = Quotas.of(shards.size(), candidates);
        int[] load = new int[candidates.size()];
        List<Integer> orphans = new ArrayList<>();
        for (int shard : shards) {
            int kept = indexOf(candidates, previousOwners[shard]);
            if (kept >= 0 && load[kept] < quotas[kept]) {
                owners[shard] = candidates.get(kept).id();
                load[kept]++;
            } else {
                orphans.add(shard);
            }
        }
        for (int shard : orphans) {
            int furthest = 0;
            for (int i = 1; i < candidates.size(); i++) {
                if (quotas[i] - load[i] > quotas[furthest] - load[furthest]) {
                    furthest = i;
                }
            }
            owners[shard] = candidates.get(furthest).id();
            load[furthest]++;
        }
    }

    /**
     * The members that may hold shards, sorted by id so that the order they were given in never matters.
     */
    static List<Member> eligible(Collection<Member> members) {
        Set<Integer> seen = new HashSet<>();
        for (Member member : members) {
            if (!seen.add(member.id())) {
                throw new IllegalArgumentException("member " + member.id() + " is listed twice");
            }
        }
        return members.stream()
                .filter(member -> member.weight() > 0)
                .sorted(Comparator.comparingInt(Member::id))
                .collect(Collectors.toList());
    }

    static int[] previousOwners(ShardCount shardCount, Optional<Assignment> previous) {
        int[] owners = new int[shardCount.value()];
        Arrays.fill(owners, Assignment.NOBODY);
        previous.ifPresent(assignment -> {
            if (!assignment.shardCount().equals(shardCount)) {
                throw new IllegalArgumentException("the previous assignment has " + assignment.shardCount().value()
                        + " shards, not " + shardCount.value() + "; the shard count never changes");
            }
            for (int shard = 0; shard < owners.length; shard++) {
                owners[shard] = assignment.owner(shard).orElse(Assignment.NOBODY);
            }
        });
        return owners;
    }

    private static List<Member> inZone(List<Member> members, String zone) {
        return members.stream().filter(member -> member.zone().equals(zone)).collect(Collectors.toList());
    }

    private static int indexOf(List<Member> candidates, int id) {
        for (int i = 0; i < candidates.size(); i++) {
            if (candidates.get(i).id() == id) {
                return i;
            }
        }
        return -1;
    }
}
