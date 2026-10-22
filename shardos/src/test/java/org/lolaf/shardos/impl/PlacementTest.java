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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Placement;
import org.lolaf.shardos.api.ShardCount;

class PlacementTest {

    private static final Epoch EPOCH = Epoch.of(1, 1);
    private static final int RUNS = 300;

    // ------------------------------------------------------------------ spread

    @Test
    void shares_follow_weights_exactly() {
        assertThat(counts(Placement.spread().place(EPOCH, ShardCount.of(1024),
                List.of(Member.of(1, 1, "a"), Member.of(2, 1, "a"), Member.of(3, 2, "b")), Optional.empty())))
                .containsEntry(1, 256).containsEntry(2, 256).containsEntry(3, 512);
        // 1000 split 1:2:3 is 166.7, 333.3 and 500: the one shard left over goes to the largest remainder.
        assertThat(counts(Placement.spread().place(EPOCH, ShardCount.of(1000),
                List.of(Member.of(1, 1, "a"), Member.of(2, 2, "a"), Member.of(3, 3, "a")), Optional.empty())))
                .containsEntry(1, 167).containsEntry(2, 333).containsEntry(3, 500);
    }

    @Test
    void every_share_ends_on_its_quota_and_only_forced_shards_move() {
        Random random = new Random(1);
        for (int run = 0; run < RUNS; run++) {
            ShardCount count = ShardCount.of(1 + random.nextInt(2000));
            Assignment previous = Placement.spread().place(EPOCH, count, members(random), Optional.empty());
            List<Member> members = members(random);

            Assignment next = Placement.spread().place(EPOCH, count, members, Optional.of(previous));

            List<Member> eligible = AffinityPlacement.eligible(members);
            int[] quotas = Quotas.of(count.value(), eligible);
            Map<Integer, Integer> counts = counts(next);
            for (int i = 0; i < eligible.size(); i++) {
                assertThat(counts.getOrDefault(eligible.get(i).id(), 0)).as("run %s, member %s", run, eligible.get(i))
                        .isEqualTo(quotas[i]);
            }
            for (int shard = 0; shard < count.value(); shard++) {
                assertThat(next.owner(shard).isPresent()).as("run %s, shard %s", run, shard).isEqualTo(!eligible.isEmpty());
            }
            assertThat(moved(previous, next)).as("run %s", run).isEqualTo(forcedMoves(previous, eligible, quotas));
        }
    }

    @Test
    void the_order_members_are_given_in_never_matters() {
        Random random = new Random(2);
        for (int run = 0; run < RUNS; run++) {
            ShardCount count = ShardCount.of(1 + random.nextInt(500));
            List<Member> members = members(random);
            Assignment previous = Placement.spread().withStandbys(2).place(EPOCH, count, members(random), Optional.empty());
            List<Member> shuffled = new ArrayList<>(members);
            Collections.shuffle(shuffled, random);

            Placement placement = Placement.spread().withStandbys(2);
            assertThat(placement.place(EPOCH, count, shuffled, Optional.of(previous)))
                    .isEqualTo(placement.place(EPOCH, count, members, Optional.of(previous)));
        }
    }

    @Test
    void with_no_member_able_to_own_nobody_owns_anything() {
        Assignment none = Placement.spread().place(EPOCH, ShardCount.of(16), List.of(), Optional.empty());
        Assignment drained = Placement.spread().place(EPOCH, ShardCount.of(16),
                List.of(Member.of(1, 0, "a"), Member.of(2, 0, "b")), Optional.empty());

        assertThat(counts(none)).isEmpty();
        assertThat(counts(drained)).isEmpty();
    }

    @Test
    void a_lost_zone_is_spread_over_the_survivors_rather_than_piled_on_one() {
        List<Member> three = List.of(Member.of(1, 1, "a"), Member.of(2, 1, "a"), Member.of(3, 1, "b"),
                Member.of(4, 1, "b"), Member.of(5, 1, "c"), Member.of(6, 1, "c"));
        Assignment before = Placement.spread().place(EPOCH, ShardCount.of(600), three, Optional.empty());

        Assignment after = Placement.spread().place(EPOCH, ShardCount.of(600), three.subList(0, 4), Optional.of(before));

        assertThat(counts(after)).containsOnly(Map.entry(1, 150), Map.entry(2, 150), Map.entry(3, 150), Map.entry(4, 150));
        assertThat(moved(before, after)).as("zone c's 200 shards, and nothing else").isEqualTo(200);
    }

    @Test
    void a_previous_assignment_of_another_size_or_a_duplicated_member_is_refused() {
        Assignment small = Placement.spread().place(EPOCH, ShardCount.of(4), List.of(Member.of(1)), Optional.empty());

        assertThatThrownBy(() -> Placement.spread().place(EPOCH, ShardCount.of(8), List.of(Member.of(1)), Optional.of(small)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("never changes");
        assertThatThrownBy(() -> Placement.spread().place(EPOCH, ShardCount.of(8),
                List.of(Member.of(1), Member.of(1, 2, "b")), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("listed twice");
    }

    // ------------------------------------------------------------------ affinity

    @Test
    void a_shard_lands_in_its_preferred_zone_when_that_zone_has_a_member() {
        List<Member> members = List.of(Member.of(1, 1, "eu"), Member.of(2, 1, "eu"), Member.of(3, 1, "us"));
        Placement placement = Placement.affinity(shard -> shard < 100 ? "eu" : shard < 150 ? "us" : "mars");

        Assignment assignment = placement.place(EPOCH, ShardCount.of(200), members, Optional.empty());

        for (int shard = 0; shard < 100; shard++) {
            assertThat(assignment.owner(shard).getAsInt()).isIn(1, 2);
        }
        for (int shard = 100; shard < 150; shard++) {
            assertThat(assignment.owner(shard)).hasValue(3);
        }
        assertThat(assignment.ownedBy(1).length + assignment.ownedBy(2).length + assignment.ownedBy(3).length)
                .isEqualTo(200);
        assertThat(java.util.Arrays.stream(assignment.ownedBy(1)).filter(shard -> shard < 100).count())
                .as("eu's own shards are shared by weight inside eu").isEqualTo(50);
    }

    // ------------------------------------------------------------------ standbys

    @Test
    void standbys_are_other_nodes_in_other_zones_whenever_the_members_allow() {
        Random random = new Random(3);
        for (int run = 0; run < RUNS; run++) {
            ShardCount count = ShardCount.of(1 + random.nextInt(400));
            List<Member> members = members(random);
            int standbys = random.nextInt(4);
            Assignment previous = Placement.spread().withStandbys(standbys).place(EPOCH, count, members(random), Optional.empty());

            Assignment assignment = Placement.spread().withStandbys(standbys).place(EPOCH, count, members, Optional.of(previous));

            List<Member> eligible = AffinityPlacement.eligible(members);
            Map<Integer, String> zoneOf = eligible.stream().collect(Collectors.toMap(Member::id, Member::zone));
            for (int shard = 0; shard < count.value(); shard++) {
                if (assignment.owner(shard).isEmpty()) {
                    assertThat(assignment.standbys(shard)).isEmpty();
                    continue;
                }
                int owner = assignment.owner(shard).getAsInt();
                int[] chosen = assignment.standbys(shard);
                assertThat(chosen).as("run %s shard %s", run, shard)
                        .hasSize(Math.min(standbys, eligible.size() - 1))
                        .doesNotContain(owner)
                        .doesNotHaveDuplicates();
                Set<String> used = new HashSet<>();
                used.add(zoneOf.get(owner));
                for (int standby : chosen) {
                    boolean newZoneLeft = eligible.stream().anyMatch(member -> member.id() != owner
                            && !contains(chosen, member.id()) && !used.contains(member.zone()));
                    if (newZoneLeft) {
                        assertThat(used).as("run %s shard %s standby %s", run, shard, standby)
                                .doesNotContain(zoneOf.get(standby));
                    }
                    used.add(zoneOf.get(standby));
                }
            }
        }
    }

    @Test
    void unchanged_members_keep_their_standbys() {
        List<Member> members = List.of(Member.of(1, 1, "a"), Member.of(2, 1, "b"), Member.of(3, 1, "c"), Member.of(4, 1, "a"));
        Placement placement = Placement.spread().withStandbys(2);
        Assignment first = placement.place(EPOCH, ShardCount.of(64), members, Optional.empty());

        assertThat(placement.place(Epoch.of(2, 1), ShardCount.of(64), members, Optional.of(first)))
                .usingRecursiveComparison().ignoringFields("epoch").isEqualTo(first);
    }

    @Test
    void standing_by_is_shared_evenly() {
        List<Member> members = List.of(Member.of(1, 1, "a"), Member.of(2, 1, "a"), Member.of(3, 1, "b"),
                Member.of(4, 1, "b"), Member.of(5, 1, "c"), Member.of(6, 1, "c"));

        Assignment assignment = Placement.spread().withStandbys(1).place(EPOCH, ShardCount.of(600), members, Optional.empty());

        Map<Integer, Integer> load = new HashMap<>();
        for (int shard = 0; shard < 600; shard++) {
            for (int standby : assignment.standbys(shard)) {
                load.merge(standby, 1, Integer::sum);
            }
        }
        assertThat(load.values()).allSatisfy(n -> assertThat(n).isBetween(95, 105));
    }

    // ------------------------------------------------------------------ helpers

    private static List<Member> members(Random random) {
        int size = random.nextInt(13);
        Set<Integer> ids = new HashSet<>();
        List<Member> members = new ArrayList<>();
        while (members.size() < size) {
            int id = random.nextInt(40);
            if (ids.add(id)) {
                members.add(Member.of(id, random.nextInt(6), "zone-" + random.nextInt(3)));
            }
        }
        return members;
    }

    private static Map<Integer, Integer> counts(Assignment assignment) {
        Map<Integer, Integer> counts = new HashMap<>();
        for (int shard = 0; shard < assignment.shardCount().value(); shard++) {
            assignment.owner(shard).ifPresent(owner -> counts.merge(owner, 1, Integer::sum));
        }
        return counts;
    }

    private static int moved(Assignment before, Assignment after) {
        int moved = 0;
        for (int shard = 0; shard < before.shardCount().value(); shard++) {
            if (before.owner(shard).isPresent() && !before.owner(shard).equals(after.owner(shard))) {
                moved++;
            }
        }
        return moved;
    }

    /**
     * The fewest moves any placement could make: a previous owner keeps at most its quota, and an owner that is gone
     * or drained keeps nothing.
     */
    private static int forcedMoves(Assignment previous, List<Member> eligible, int[] quotas) {
        Map<Integer, Integer> before = counts(previous);
        int owned = before.values().stream().mapToInt(Integer::intValue).sum();
        int kept = 0;
        for (int i = 0; i < eligible.size(); i++) {
            kept += Math.min(before.getOrDefault(eligible.get(i).id(), 0), quotas[i]);
        }
        return owned - kept;
    }

    private static boolean contains(int[] values, int value) {
        for (int v : values) {
            if (v == value) {
                return true;
            }
        }
        return false;
    }
}
