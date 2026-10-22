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

import java.nio.charset.StandardCharsets;
import java.util.Objects;

import lombok.Value;

/**
 * A node that can own shards, with its share and where it runs.
 *
 * <p>The share of shards follows the weight; a weight of 0 drains the node, which then owns nothing and stands by for
 * nothing while staying in the cluster. The zone is opaque: shardos only compares zones for equality.
 */
@Value
public class Member {

    /**
     * The zone of a member that names none, so a cluster that never mentions zones is one zone.
     */
    public static final String DEFAULT_ZONE = "default";

    /**
     * The largest weight, so it fits the assignment's 16-bit field.
     */
    public static final int MAX_WEIGHT = 65_535;

    /**
     * The longest zone in UTF-8 bytes, so it fits the assignment's one-byte length.
     */
    public static final int MAX_ZONE_BYTES = 255;

    int id;
    int weight;
    String zone;

    private Member(int id, int weight, String zone) {
        if (id < 0 || id > Assignment.MAX_NODE_ID) {
            throw new IllegalArgumentException("member id must be 0 to " + Assignment.MAX_NODE_ID + ", but was " + id);
        }
        if (weight < 0 || weight > MAX_WEIGHT) {
            throw new IllegalArgumentException("weight must be 0 to " + MAX_WEIGHT + ", but member " + id + " has "
                    + weight);
        }
        int zoneBytes = Objects.requireNonNull(zone, "zone").getBytes(StandardCharsets.UTF_8).length;
        if (zoneBytes < 1 || zoneBytes > MAX_ZONE_BYTES) {
            throw new IllegalArgumentException("zone must be 1 to " + MAX_ZONE_BYTES + " bytes of UTF-8, but member " + id
                    + " has " + zoneBytes);
        }
        this.id = id;
        this.weight = weight;
        this.zone = zone;
    }

    public static Member of(int id, int weight, String zone) {
        return new Member(id, weight, zone);
    }

    public static Member of(int id) {
        return new Member(id, 1, DEFAULT_ZONE);
    }
}
