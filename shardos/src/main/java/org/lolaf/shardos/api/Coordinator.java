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

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The control plane shardos runs on: a leader election that names one leader per term, knows the members, and can
 * tell every node cheaply that the leader's assignment changed. {@code shardos-primos} implements it on primos.
 */
public interface Coordinator {

    int selfId();

    /**
     * The nodes that own shards, this one included. A node that votes but runs no application, such as a witness, is
     * not one of them.
     */
    List<Node> members();

    /**
     * Tells every node that this leader's assignment changed.
     *
     * @return the epoch the change is published under, or empty when this node is not leading
     */
    Optional<Epoch> publish();

    /**
     * While this node leads, the instant, on {@link System#nanoTime()}'s base, by which a quorum had last confirmed
     * it; empty otherwise. A leader cannot renew its own lease, so its lease runs from here, and must not outlive the
     * leadership: a successor may be elected no sooner than an election timeout after this.
     */
    OptionalLong leadershipConfirmedNanos();

    /**
     * Registers the one listener shardos uses. Called back on the election's own thread, so it must not block.
     */
    void listen(CoordinatorListener listener);
}
