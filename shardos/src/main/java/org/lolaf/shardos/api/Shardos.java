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
import java.util.Optional;
import java.util.OptionalInt;

import org.lolaf.shardos.impl.DefaultShardos;

/**
 * A node's view of the cluster's shards: created from its settings, started once, stopped once.
 */
public interface Shardos extends AutoCloseable {

    /**
     * A node, not yet started.
     *
     * @throws IllegalArgumentException when a setting is out of range
     * @throws IllegalStateException    when the settings name no secret and are not unauthenticated
     */
    static Shardos create(ShardosSettings settings) {
        return new DefaultShardos(settings);
    }

    void start();

    /**
     * Stops this node acting before returning: it owns nothing from then on, and the listener is told every shard it
     * acted on is released. Close it before the coordinator, because a leader counts a departed node's lease as
     * expired at once.
     */
    @Override
    void close();

    /**
     * The assignment this node last computed or applied, empty before the first.
     */
    Optional<Assignment> assignment();

    /**
     * The epoch of the assignment in force here: carry it with every action on a shard.
     */
    Optional<Epoch> epoch();

    /**
     * Who owns a shard and the epoch that says so, read together; with an acknowledged handover, a shard is this
     * node's only while its lease is live. Before the first assignment, empty.
     */
    Optional<Ownership> ownership(int shard);

    Optional<Ownership> ownership(String key);

    /**
     * Whether this node owns a shard right now. For anything with a side effect, read {@link #ownership(int)}
     * instead, which carries the epoch to fence it with.
     */
    boolean owns(int shard);

    boolean owns(String key);

    /**
     * The node that owns a key's shard, empty before any assignment or while nobody owns it.
     */
    OptionalInt owner(String key);

    /**
     * The shards this node may act on now: assigned to it, and with an acknowledged handover, under a live lease.
     */
    int[] ownedShards();

    /**
     * How long this node's lease has left, with an acknowledged handover: do not start an action that could outlast
     * it. Empty with a fenced handover, or while there is no lease.
     */
    Optional<Duration> leaseRemaining();

    /**
     * Changes this node's weight and zone, and the leader replans with them; weight 0 drains the node through the
     * usual handover, without a restart. Callable from any thread.
     */
    void declare(int weight, String zone);

    /**
     * Confirms this node stopped working on a shard it was told to release, when its settings choose
     * {@link ReleaseConfirmation#BY_APPLICATION}. Callable from any thread.
     */
    void released(int shard);
}
