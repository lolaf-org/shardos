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
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Placement;
import org.lolaf.shardos.api.ShardCount;

/**
 * Adds standbys to another placement's owners. A candidate in a zone not yet used by the shard's owner and standbys
 * always beats one in a used zone; then the one standing by for fewest shards; then the lowest id.
 */
public final class StandbyPlacement implements Placement {

    private final Placement ownerPlacement;
    private final int standbyCount;

    public StandbyPlacement(Placement ownerPlacement, int standbyCount) {
        if (standbyCount < 0 || standbyCount > Assignment.MAX_STANDBYS) {
            throw new IllegalArgumentException("standbys must be 0 to " + Assignment.MAX_STANDBYS + ", but was " + standbyCount);
        }
        this.ownerPlacement = ownerPlacement;
        this.standbyCount = standbyCount;
    }

    @Override
    public Assignment place(Epoch epoch, ShardCount shardCount, Collection<Member> members,
                            Optional<Assignment> previous) {
        Assignment placed = ownerPlacement.place(epoch, shardCount, members, previous);
        Map<Integer, Member> eligible = Member.byId(AffinityPlacement.eligible(members));
        Map<Integer, Integer> standbyLoad = new HashMap<>();

        Assignment.Builder builder = Assignment.builder(epoch, shardCount);
        shardCount.shards().forEach(shard -> placed.owner(shard).ifPresent(owner -> {
            int[] previousStandbys = previous.map(assignment -> assignment.standbys(shard)).orElse(Shards.NONE);
            builder.owner(shard, owner);
            builder.standbys(shard, standbysFor(owner, previousStandbys, eligible, standbyLoad));
        }));
        return builder.build();
    }

    /**
     * A previous standby is kept while it stays valid, unless it sits in a used zone and a free member offers a new one.
     */
    private int[] standbysFor(int owner, int[] previousStandbys, Map<Integer, Member> eligible,
                              Map<Integer, Integer> standbyLoad) {
        List<Integer> chosen = new ArrayList<>();
        Set<String> usedZones = new HashSet<>();
        Optional.ofNullable(eligible.get(owner)).ifPresent(member -> usedZones.add(member.zone()));
        for (int kept : previousStandbys) {
            Member member = eligible.get(kept);
            if (chosen.size() < standbyCount && member != null && kept != owner
                    && (!usedZones.contains(member.zone()) || !anyFreeInNewZone(eligible.values(), owner, chosen, usedZones))) {
                choose(member, chosen, usedZones, standbyLoad);
            }
        }
        while (chosen.size() < standbyCount) {
            Optional<Member> best = eligible.values().stream()
                    .filter(candidate -> isFree(candidate, owner, chosen))
                    .min(preference(usedZones, standbyLoad));
            if (best.isEmpty()) {
                break;
            }
            choose(best.get(), chosen, usedZones, standbyLoad);
        }
        return chosen.stream().mapToInt(Integer::intValue).toArray();
    }

    private static Comparator<Member> preference(Set<String> usedZones, Map<Integer, Integer> standbyLoad) {
        return Comparator.comparing((Member member) -> usedZones.contains(member.zone()))
                .thenComparingInt(member -> standbyLoad.getOrDefault(member.id(), 0))
                .thenComparingInt(Member::id);
    }

    private static boolean isFree(Member member, int owner, List<Integer> chosen) {
        return member.id() != owner && !chosen.contains(member.id());
    }

    private static boolean anyFreeInNewZone(Collection<Member> eligible, int owner, List<Integer> chosen,
                                            Set<String> usedZones) {
        return eligible.stream().anyMatch(member -> isFree(member, owner, chosen) && !usedZones.contains(member.zone()));
    }

    private static void choose(Member member, List<Integer> chosen, Set<String> usedZones,
                               Map<Integer, Integer> standbyLoad) {
        chosen.add(member.id());
        usedZones.add(member.zone());
        standbyLoad.merge(member.id(), 1, Integer::sum);
    }
}
