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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Arrays;

import org.junit.jupiter.api.Test;

class AssignmentCodecTest {

    // Two shards: 0 owned by node 1 with node 2 standing by, 1 being released by node 3. Pinned because these are the
    // bytes nodes of different versions exchange.
    private static final String GOLDEN = "53485244" + "01" + "01" + "00000000"
            + "0000000000000007" + "0000000000000002" + "00000002"
            + "0001" + "ffff" + "01" + "0002"
            + "ffff" + "0003" + "00";

    private static Assignment golden() {
        return Assignment.builder(Epoch.of(7, 2), ShardCount.of(2))
                .owner(0, 1).standbys(0, 2)
                .releasing(1, 3)
                .build();
    }

    @Test
    void an_assignment_encodes_to_the_specified_bytes() {
        assertThat(hex(AssignmentCodec.encode(golden()))).isEqualTo(GOLDEN);
    }

    @Test
    void decoding_gives_back_an_equal_assignment() {
        assertThat(AssignmentCodec.decode(bytes(GOLDEN))).isEqualTo(golden());
    }

    @Test
    void an_acknowledged_assignment_carries_its_lease() {
        Assignment acknowledged = Assignment.builder(Epoch.of(7, 2), ShardCount.of(2))
                .handover(Handover.ACKNOWLEDGED, 0xFFFF_FFFFL).owner(0, 1).releasing(1, 3).build();

        Assignment decoded = AssignmentCodec.decode(AssignmentCodec.encode(acknowledged));

        assertThat(decoded).isEqualTo(acknowledged);
        assertThat(decoded.handover()).isEqualTo(Handover.ACKNOWLEDGED);
        assertThat(decoded.leaseMillis()).as("read unsigned").isEqualTo(0xFFFF_FFFFL);
    }

    @Test
    void a_large_assignment_round_trips() {
        ShardCount count = ShardCount.of(ShardCount.MAX);
        Assignment.Builder builder = Assignment.builder(Epoch.of(Long.MAX_VALUE, Long.MAX_VALUE), count);
        for (int shard = 0; shard < count.value(); shard++) {
            builder.owner(shard, shard % (Assignment.MAX_NODE_ID + 1)).standbys(shard, (shard + 1) % 1000);
        }
        Assignment assignment = builder.build();

        assertThat(AssignmentCodec.decode(AssignmentCodec.encode(assignment))).isEqualTo(assignment);
    }

    @Test
    void anything_malformed_is_refused_with_its_reason() {
        byte[] good = bytes(GOLDEN);

        assertRefused(replace(good, 0, "00000000"), "not a shardos assignment");
        assertRefused(replace(good, 4, "02"), "format 2 is not supported");
        assertRefused(Arrays.copyOf(good, good.length - 1), "truncated");
        assertRefused(Arrays.copyOf(good, good.length + 1), "after the last shard");
        assertRefused(replace(good, 26, "00000000"), "shard count");
        assertRefused(replace(good, 26, "00ffffff"), "shard count");
        assertRefused(replace(good, 34, "10"), "claims");
        assertRefused(replace(good, 37, "0001"), "granted only once released");
        assertRefused(replace(good, 5, "07"), "handover 7 is not known");
    }

    private static void assertRefused(byte[] bytes, String reason) {
        assertThatThrownBy(() -> AssignmentCodec.decode(bytes))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(reason);
    }

    private static byte[] replace(byte[] bytes, int offset, String hex) {
        byte[] copy = bytes.clone();
        byte[] patch = bytes(hex);
        System.arraycopy(patch, 0, copy, offset, patch.length);
        return copy;
    }

    private static String hex(byte[] bytes) {
        StringBuilder out = new StringBuilder();
        for (byte b : bytes) {
            out.append(String.format("%02x", b));
        }
        return out.toString();
    }

    private static byte[] bytes(String hex) {
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
        }
        return out;
    }
}
