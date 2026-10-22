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
package org.lolaf.shardos.examples;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.IntFunction;

import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Placement;
import org.lolaf.shardos.api.ShardCount;

/**
 * What the leader computes, without a cluster: twelve shards placed over two zones with one standby each, then what
 * moves when a node joins and when one is drained. Every placement starts from the one in force, so only the shards a
 * change forces move.
 */
public final class PlacementExample {

    private static final ShardCount SHARDS = ShardCount.of(12);
    private static final IntFunction<String> PREFERRED_ZONE = shard -> shard < 6 ? "eu-west" : "us-east";
    private static final Placement PLACEMENT = Placement.affinity(PREFERRED_ZONE).withStandbys(1);

    private PlacementExample() {
    }

    public static void main(String[] args) {
        List<Member> members = new ArrayList<>(List.of(
                Member.of(1, 1, "eu-west"),
                Member.of(2, 1, "eu-west"),
                Member.of(3, 1, "us-east")));
        Assignment first = place(1, members, null);
        print("shards 0 to 5 prefer eu-west, 6 to 11 us-east", first, members);

        members.add(Member.of(4, 2, "us-east"));
        Assignment joined = place(2, members, first);
        print("node 4 joins us-east with weight 2", joined, members);
        printMoves(first, joined);

        members.set(0, Member.of(1, 0, "eu-west"));
        Assignment drained = place(3, members, joined);
        print("node 1 is drained with weight 0", drained, members);
        printMoves(joined, drained);
    }

    private static Assignment place(long version, List<Member> members, Assignment inForce) {
        return PLACEMENT.place(Epoch.of(1, version), SHARDS, members, Optional.ofNullable(inForce));
    }

    private static void print(String title, Assignment assignment, List<Member> members) {
        Map<Integer, String> zones = new TreeMap<>();
        members.forEach(member -> zones.put(member.id(), member.zone()));
        System.out.printf("%n%s%n shard  prefers   owner        standby%n", title);
        for (int shard = 0; shard < SHARDS.value(); shard++) {
            int owner = assignment.owner(shard).getAsInt();
            int[] standbys = assignment.standbys(shard);
            String standby = standbys.length == 0 ? "-" : standbys[0] + " " + zones.get(standbys[0]);
            System.out.printf(" %5d  %-8s  %d %-9s  %s%n", shard, PREFERRED_ZONE.apply(shard), owner, zones.get(owner),
                    standby);
        }
    }

    private static void printMoves(Assignment before, Assignment after) {
        List<String> moves = new ArrayList<>();
        for (int shard = 0; shard < SHARDS.value(); shard++) {
            int from = before.owner(shard).getAsInt();
            int to = after.owner(shard).getAsInt();
            if (from != to) {
                moves.add("shard " + shard + " from node " + from + " to node " + to);
            }
        }
        System.out.printf(" %d of %d shards moved: %s%n", moves.size(), SHARDS.value(),
                moves.isEmpty() ? "none" : String.join(", ", moves));
    }
}
