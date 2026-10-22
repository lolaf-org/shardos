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

import java.time.Duration;
import java.util.List;

import lombok.Builder;
import lombok.NonNull;
import lombok.Singular;
import lombok.ToString;
import lombok.Value;

/**
 * How a node runs, handed to {@link Shardos#create(ShardosSettings)}, which rejects a value out of range.
 */
@Value
@Builder
public class ShardosSettings {

    @NonNull
    Coordinator coordinator;
    @NonNull
    Transport transport;
    @NonNull
    ShardCount shardCount;
    @NonNull
    @Builder.Default
    Placement placement = Placement.spread();

    /**
     * Told of every change to this node's shards.
     */
    @NonNull
    @Builder.Default
    ShardsListener listener = (acquired, released, epoch) -> {
    };

    /**
     * This node's share of shards, changeable later with {@link Shardos#declare(int, String)}.
     */
    @Builder.Default
    int weight = 1;
    @NonNull
    @Builder.Default
    String zone = Member.DEFAULT_ZONE;

    /**
     * How shards move between nodes. Every node of a cluster must use the same.
     */
    @NonNull
    @Builder.Default
    Handover handover = Handover.FENCED;

    /**
     * How long an owner's lease lasts in an {@link Handover#ACKNOWLEDGED} handover, renewed every third of it. The
     * leader's value is the one every node uses. Longer tolerates longer pauses, and makes a crashed owner's shards wait
     * longer before moving.
     */
    @NonNull
    @Builder.Default
    Duration leaseDuration = Duration.ofSeconds(10);

    /**
     * How much faster one node's clock may run than another's over a lease, 0 to 1. The leader waits this much longer
     * than the lease before granting a lapsed owner's shards.
     */
    @Builder.Default
    double leaseDrift = 0.01;

    /**
     * Who confirms that a node stopped working on a shard it releases. Only an {@link Handover#ACKNOWLEDGED} handover
     * asks.
     */
    @NonNull
    @Builder.Default
    ReleaseConfirmation releaseConfirmation = ReleaseConfirmation.AUTOMATIC;

    /**
     * How long a member may stay unreachable before its shards move. Keep it well above the election's own probe
     * timeout and the longest pause expected: a member that announces its departure is reassigned at once.
     */
    @NonNull
    @Builder.Default
    Duration silenceGrace = Duration.ofSeconds(30);

    /**
     * The secrets every node shares: the first signs, any verifies, so a rotation lists the old and the new. Required
     * unless {@link #unauthenticated()}.
     */
    @Singular
    @ToString.Exclude
    List<byte[]> secrets;
    @NonNull
    @Builder.Default
    String secretAlgorithm = "HmacSHA256";

    /**
     * No authentication, for a network every host on which is trusted: anyone who can reach the port can then decide
     * which shards a node owns, so it is never the default.
     */
    boolean unauthenticated;
}
