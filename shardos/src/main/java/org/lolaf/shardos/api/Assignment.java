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

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.SortedMap;
import java.util.TreeMap;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;

/**
 * Which node owns each shard in one epoch, which node is releasing it, and which nodes stand by for it.
 *
 * <p>A shard has at most one of an owner or a releasing node. Releasing is the first half of an acknowledged
 * handover: the node named must stop working on the shard and say so before the leader grants it to anyone, so for
 * that time the shard has no owner at all.
 */
@Getter
@EqualsAndHashCode
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public final class Assignment {

    /**
     * The largest node id, so it fits a 16-bit field with one value left over to mean "nobody".
     */
    public static final int MAX_NODE_ID = 65_534;

    /**
     * The most standbys a shard may have. A handful is all any placement needs, and the bound keeps a decoded
     * assignment from asking for unbounded memory.
     */
    public static final int MAX_STANDBYS = 15;

    /**
     * The longest lease, so it fits the assignment's 32-bit field.
     */
    public static final long MAX_LEASE_MILLIS = 0xFFFF_FFFFL;

    /**
     * The node id that fills a shard's slot while nobody holds it.
     */
    public static final int NOBODY = -1;

    private static final int[] NO_STANDBYS = new int[0];

    private final Epoch epoch;
    private final ShardCount shardCount;
    /**
     * How the leader that published this moves shards; every node must run the same.
     */
    private final Handover handover;
    /**
     * The leader's lease length, which every owner uses for its own lease so that none outlives the leader's wait.
     * Zero for {@link Handover#FENCED}, which has no leases.
     */
    private final long leaseMillis;
    /**
     * Every member's weight and zone as the leader placed with them, by ascending id: a new leader starts from these
     * rather than reshuffling while it waits to hear each node.
     */
    private final List<Member> members;
    @Getter(AccessLevel.NONE)
    private final int[] owners;
    @Getter(AccessLevel.NONE)
    private final int[] releasing;
    @Getter(AccessLevel.NONE)
    private final int[][] standbys;

    public static Builder builder(Epoch epoch, ShardCount shardCount) {
        return new Builder(epoch, shardCount);
    }

    /**
     * The node that owns a shard, empty while nobody does.
     */
    public OptionalInt owner(int shard) {
        shardCount.requireShard(shard);
        return present(owners[shard]);
    }

    public boolean isOwnedBy(int shard, int nodeId) {
        shardCount.requireShard(shard);
        return owners[shard] == nodeId;
    }

    /**
     * The node that must stop working on a shard before it is granted again, empty unless a handover is under way.
     */
    public OptionalInt releasing(int shard) {
        shardCount.requireShard(shard);
        return present(releasing[shard]);
    }

    public boolean isBeingReleasedBy(int shard, int nodeId) {
        shardCount.requireShard(shard);
        return releasing[shard] == nodeId;
    }

    /**
     * The nodes standing by for a shard, in the order they would take it over.
     */
    public int[] standbys(int shard) {
        shardCount.requireShard(shard);
        return standbys[shard].clone();
    }

    /**
     * The shards a node owns, in ascending order.
     */
    public int[] ownedBy(int nodeId) {
        return shardCount.shards().filter(shard -> owners[shard] == nodeId).toArray();
    }

    /**
     * Whether another assignment puts the same nodes in the same places, whatever its epoch.
     */
    public boolean hasSameShardsAs(Assignment other) {
        return Arrays.equals(owners, other.owners) && Arrays.equals(releasing, other.releasing)
                && Arrays.deepEquals(standbys, other.standbys);
    }

    /**
     * The same shards under the epoch, handover and members the leader publishes them with: a placement is computed
     * before the election says which epoch publishes it.
     */
    public Assignment stamped(Epoch next, Handover nextHandover, long nextLeaseMillis, Collection<Member> placedWith) {
        return new Assignment(next, shardCount, nextHandover, requireLease(nextHandover, nextLeaseMillis),
                List.copyOf(Member.byId(placedWith).values()), owners, releasing, standbys);
    }

    @Override
    public String toString() {
        return "Assignment(" + epoch + ", " + shardCount.value() + " shards)";
    }

    private static OptionalInt present(int nodeId) {
        return nodeId == NOBODY ? OptionalInt.empty() : OptionalInt.of(nodeId);
    }

    private static long requireLease(Handover handover, long leaseMillis) {
        Objects.requireNonNull(handover, "handover");
        if (leaseMillis < 0 || leaseMillis > MAX_LEASE_MILLIS || (handover == Handover.ACKNOWLEDGED && leaseMillis == 0)) {
            throw new IllegalArgumentException("lease of " + leaseMillis + "ms is not valid for " + handover);
        }
        return leaseMillis;
    }

    /**
     * Builds an assignment shard by shard. Every shard starts with no owner, nobody releasing it and no standby.
     */
    public static final class Builder {

        private final Epoch epoch;
        private final ShardCount shardCount;
        private final int[] owners;
        private final int[] releasing;
        private final int[][] standbys;
        private Handover handover;
        private long leaseMillis;
        private SortedMap<Integer, Member> members;

        private Builder(Epoch epoch, ShardCount shardCount) {
            this.epoch = Objects.requireNonNull(epoch, "epoch");
            this.shardCount = Objects.requireNonNull(shardCount, "shardCount");
            this.owners = new int[shardCount.value()];
            this.releasing = new int[shardCount.value()];
            this.standbys = new int[shardCount.value()][];
            this.handover = Handover.FENCED;
            this.members = new TreeMap<>();
            Arrays.fill(owners, NOBODY);
            Arrays.fill(releasing, NOBODY);
            Arrays.fill(standbys, NO_STANDBYS);
        }

        /**
         * @param leaseMillis positive for {@link Handover#ACKNOWLEDGED}, and at most {@link #MAX_LEASE_MILLIS}
         */
        public Builder handover(Handover handover, long leaseMillis) {
            this.leaseMillis = requireLease(handover, leaseMillis);
            this.handover = handover;
            return this;
        }

        /**
         * @throws IllegalArgumentException when a member is listed twice
         */
        public Builder members(Collection<Member> placedWith) {
            this.members = Member.byId(placedWith);
            return this;
        }

        public Builder owner(int shard, int nodeId) {
            shardCount.requireShard(shard);
            owners[shard] = Node.requireId(nodeId);
            return this;
        }

        public Builder releasing(int shard, int nodeId) {
            shardCount.requireShard(shard);
            releasing[shard] = Node.requireId(nodeId);
            return this;
        }

        public Builder standbys(int shard, int... nodeIds) {
            shardCount.requireShard(shard);
            if (nodeIds.length > MAX_STANDBYS) {
                throw new IllegalArgumentException("a shard may have at most " + MAX_STANDBYS + " standbys, but "
                        + shard + " was given " + nodeIds.length);
            }
            int[] copy = nodeIds.clone();
            Arrays.stream(copy).forEach(Node::requireId);
            if (Arrays.stream(copy).distinct().count() != copy.length) {
                throw new IllegalArgumentException("shard " + shard + " names a standby twice: " + Arrays.toString(copy));
            }
            standbys[shard] = copy;
            return this;
        }

        /**
         * @throws IllegalArgumentException when a shard has both an owner and a releasing node, or a standby that is
         *                                  also its owner or the node releasing it
         */
        public Assignment build() {
            shardCount.shards().forEach(this::requireConsistent);
            return new Assignment(epoch, shardCount, handover, leaseMillis, List.copyOf(members.values()),
                    owners.clone(), releasing.clone(), Arrays.stream(standbys).map(int[]::clone).toArray(int[][]::new));
        }

        private void requireConsistent(int shard) {
            if (owners[shard] != NOBODY && releasing[shard] != NOBODY) {
                throw new IllegalArgumentException("shard " + shard + " has both an owner (" + owners[shard]
                        + ") and a node releasing it (" + releasing[shard] + "); it is granted only once released");
            }
            for (int standby : standbys[shard]) {
                if (standby == owners[shard] || standby == releasing[shard]) {
                    throw new IllegalArgumentException("shard " + shard + " has node " + standby
                            + " as a standby for itself");
                }
            }
        }
    }
}
