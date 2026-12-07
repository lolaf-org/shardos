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

import java.util.Objects;
import java.util.Optional;

import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;

/**
 * A member of the cluster, as the coordinator knows it: an id, and for every node but this one, the host to reach it
 * on. The transport decides the port.
 */
@Getter
@EqualsAndHashCode
@ToString
public final class Node {

    private final int id;
    @Getter(AccessLevel.NONE)
    private final String host;
    @Getter(AccessLevel.NONE)
    private final boolean self;

    private Node(int id, String host, boolean self) {
        this.id = requireId(id);
        this.host = host;
        this.self = self;
    }

    /**
     * This node, which has no host: an election only binds locally, and shardos never connects to itself.
     */
    public static Node self(int id) {
        return new Node(id, null, true);
    }

    public static Node remote(int id, String host) {
        return new Node(id, Objects.requireNonNull(host, "host"), false);
    }

    static int requireId(int id) {
        if (id < 0 || id > Assignment.MAX_NODE_ID) {
            throw new IllegalArgumentException("node id must be 0 to " + Assignment.MAX_NODE_ID + ", but was " + id);
        }
        return id;
    }

    /**
     * Empty for this node only.
     */
    public Optional<String> host() {
        return Optional.ofNullable(host);
    }

    public boolean isSelf() {
        return self;
    }
}
