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
package org.lolaf.shardos;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.TreeMap;

import lombok.AccessLevel;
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

    static final int NOBODY = -1;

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

    private Assignment(Builder builder) {
        this.epoch = builder.epoch;
        this.shardCount = builder.shardCount;
        this.handover = builder.handover;
        this.leaseMillis = builder.leaseMillis;
        this.members = List.copyOf(builder.members.values());
        this.owners = builder.owners.clone();
        this.releasing = builder.releasing.clone();
        this.standbys = new int[builder.standbys.length][];
        for (int shard = 0; shard < standbys.length; shard++) {
            standbys[shard] = builder.standbys[shard].clone();
        }
    }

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

    /**
     * The node that must stop working on a shard before it is granted again, empty unless a handover is under way.
     */
    public OptionalInt releasing(int shard) {
        shardCount.requireShard(shard);
        return present(releasing[shard]);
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
    public int[] ownedBy(int node) {
        return Arrays.stream(shardIds()).filter(shard -> owners[shard] == node).toArray();
    }

    /**
     * The same shards under the epoch, handover and members the leader publishes them with: a placement is computed
     * before the election says which epoch publishes it.
     */
    Assignment stamped(Epoch next, Handover nextHandover, long nextLeaseMillis, Collection<Member> placedWith) {
        Builder builder = new Builder(next, shardCount).handover(nextHandover, nextLeaseMillis).members(placedWith);
        System.arraycopy(owners, 0, builder.owners, 0, owners.length);
        System.arraycopy(releasing, 0, builder.releasing, 0, releasing.length);
        for (int shard = 0; shard < standbys.length; shard++) {
            builder.standbys[shard] = standbys[shard].clone();
        }
        return new Assignment(builder);
    }

    @Override
    public String toString() {
        return "Assignment(" + epoch + ", " + shardCount.value() + " shards)";
    }

    private int[] shardIds() {
        int[] ids = new int[owners.length];
        Arrays.setAll(ids, shard -> shard);
        return ids;
    }

    private static OptionalInt present(int node) {
        return node == NOBODY ? OptionalInt.empty() : OptionalInt.of(node);
    }

    private static int requireNode(int node) {
        if (node < 0 || node > MAX_NODE_ID) {
            throw new IllegalArgumentException("node id must be 0 to " + MAX_NODE_ID + ", but was " + node);
        }
        return node;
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
        private Handover handover = Handover.FENCED;
        private long leaseMillis;
        private final Map<Integer, Member> members = new TreeMap<>();

        private Builder(Epoch epoch, ShardCount shardCount) {
            if (epoch == null || shardCount == null) {
                throw new NullPointerException("epoch and shardCount are required");
            }
            this.epoch = epoch;
            this.shardCount = shardCount;
            this.owners = new int[shardCount.value()];
            this.releasing = new int[shardCount.value()];
            this.standbys = new int[shardCount.value()][];
            Arrays.fill(owners, NOBODY);
            Arrays.fill(releasing, NOBODY);
            Arrays.fill(standbys, new int[0]);
        }

        /**
         * @param leaseMillis positive for {@link Handover#ACKNOWLEDGED}, and at most what 32 bits hold
         */
        public Builder handover(Handover handover, long leaseMillis) {
            if (handover == null) {
                throw new NullPointerException("handover");
            }
            if (leaseMillis < 0 || leaseMillis > 0xFFFF_FFFFL || (handover == Handover.ACKNOWLEDGED && leaseMillis == 0)) {
                throw new IllegalArgumentException("lease of " + leaseMillis + "ms is not valid for " + handover);
            }
            this.handover = handover;
            this.leaseMillis = leaseMillis;
            return this;
        }

        public Builder members(Collection<Member> placedWith) {
            for (Member member : placedWith) {
                if (members.putIfAbsent(member.id(), member) != null) {
                    throw new IllegalArgumentException("member " + member.id() + " is listed twice");
                }
            }
            return this;
        }

        public Builder owner(int shard, int node) {
            shardCount.requireShard(shard);
            owners[shard] = requireNode(node);
            return this;
        }

        public Builder releasing(int shard, int node) {
            shardCount.requireShard(shard);
            releasing[shard] = requireNode(node);
            return this;
        }

        public Builder standbys(int shard, int... nodes) {
            shardCount.requireShard(shard);
            if (nodes.length > MAX_STANDBYS) {
                throw new IllegalArgumentException("a shard may have at most " + MAX_STANDBYS + " standbys, but "
                        + shard + " was given " + nodes.length);
            }
            int[] copy = nodes.clone();
            for (int node : copy) {
                requireNode(node);
            }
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
            for (int shard = 0; shard < owners.length; shard++) {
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
            return new Assignment(this);
        }
    }
}
