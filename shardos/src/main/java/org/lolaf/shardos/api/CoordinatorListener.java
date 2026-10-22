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

import java.util.Optional;

/**
 * What a coordinator reports. Every method may be called on the election's own thread and must return at once.
 */
public interface CoordinatorListener {

    /**
     * Who leads, or nobody during an election.
     */
    void onLeadership(Optional<Node> leader, long term);

    /**
     * The leader published a newer assignment: fetch it from that node. Reported to the leader too.
     */
    void onPublished(Node leader, Epoch epoch);

    /**
     * A member said it is leaving: certain, so its shards may move at once.
     */
    void onDeparted(int nodeId);

    /**
     * A member stopped answering. It may be paused rather than gone, so this alone moves nothing.
     */
    void onUnreachable(int nodeId);

    void onReachable(int nodeId);
}
