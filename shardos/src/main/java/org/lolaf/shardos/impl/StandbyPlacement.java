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

    private final Placement owners;
    private final int count;

    public StandbyPlacement(Placement owners, int count) {
        if (count < 0 || count > Assignment.MAX_STANDBYS) {
            throw new IllegalArgumentException("standbys must be 0 to " + Assignment.MAX_STANDBYS + ", but was " + count);
        }
        this.owners = owners;
        this.count = count;
    }

    @Override
    public Assignment place(Epoch epoch, ShardCount shardCount, Collection<Member> members,
                            Optional<Assignment> previous) {
        Assignment placed = owners.place(epoch, shardCount, members, previous);
        List<Member> eligible = AffinityPlacement.eligible(members);
        Map<Integer, Member> byId = new HashMap<>();
        for (Member member : eligible) {
            byId.put(member.id(), member);
        }
        Map<Integer, Integer> standbyLoad = new HashMap<>();

        Assignment.Builder builder = Assignment.builder(epoch, shardCount);
        for (int shard = 0; shard < shardCount.value(); shard++) {
            if (placed.owner(shard).isEmpty()) {
                continue;
            }
            int owner = placed.owner(shard).getAsInt();
            builder.owner(shard, owner);

            List<Integer> chosen = new ArrayList<>();
            Set<String> usedZones = new HashSet<>();
            Member ownerMember = byId.get(owner);
            if (ownerMember != null) {
                usedZones.add(ownerMember.zone());
            }
            int[] before = previous.isPresent() ? previous.get().standbys(shard) : new int[0];
            for (int kept : before) {
                Member member = byId.get(kept);
                if (chosen.size() < count && member != null && kept != owner
                        && (!usedZones.contains(member.zone()) || !anyInNewZone(eligible, owner, chosen, usedZones))) {
                    choose(member, chosen, usedZones, standbyLoad);
                }
            }
            while (chosen.size() < count) {
                Member best = null;
                for (Member candidate : eligible) {
                    if (candidate.id() != owner && !chosen.contains(candidate.id())
                            && (best == null || better(candidate, best, usedZones, standbyLoad))) {
                        best = candidate;
                    }
                }
                if (best == null) {
                    break;
                }
                choose(best, chosen, usedZones, standbyLoad);
            }
            builder.standbys(shard, chosen.stream().mapToInt(Integer::intValue).toArray());
        }
        return builder.build();
    }

    private static boolean better(Member candidate, Member best, Set<String> usedZones, Map<Integer, Integer> load) {
        boolean candidateNew = !usedZones.contains(candidate.zone());
        boolean bestNew = !usedZones.contains(best.zone());
        if (candidateNew != bestNew) {
            return candidateNew;
        }
        int byLoad = Integer.compare(load.getOrDefault(candidate.id(), 0), load.getOrDefault(best.id(), 0));
        return byLoad != 0 ? byLoad < 0 : candidate.id() < best.id();
    }

    private static boolean anyInNewZone(List<Member> eligible, int owner, List<Integer> chosen, Set<String> usedZones) {
        for (Member member : eligible) {
            if (member.id() != owner && !chosen.contains(member.id()) && !usedZones.contains(member.zone())) {
                return true;
            }
        }
        return false;
    }

    private static void choose(Member member, List<Integer> chosen, Set<String> usedZones, Map<Integer, Integer> load) {
        chosen.add(member.id());
        usedZones.add(member.zone());
        load.merge(member.id(), 1, Integer::sum);
    }
}
