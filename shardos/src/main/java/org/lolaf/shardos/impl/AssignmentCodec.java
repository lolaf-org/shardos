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
package org.lolaf.shardos.impl;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import lombok.experimental.UtilityClass;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.ShardCount;

/**
 * The bytes a leader serves and a follower fetches.
 *
 * <pre>
 * offset  size  field
 *      0     4  magic 'SHRD'
 *      4     1  format version, 1
 *      5     1  handover: 1 fenced, 2 acknowledged
 *      6     4  lease, milliseconds, u32; 0 when fenced
 *     10     8  term
 *     18     8  version
 *     26     4  shard count
 *     30     2  member count
 *     32     -  per member: id u16, weight u16, zone length u8, then the zone in UTF-8
 *      -     -  per shard: owner u16, releasing u16, standby count u8, then a u16 per standby
 * </pre>
 *
 * <p>Big-endian, node ids as u16 with {@code 0xFFFF} meaning nobody. A decoded assignment goes through the same
 * builder as a computed one, so it is held to the same rules: bytes from the network are not trusted.
 */
@UtilityClass
class AssignmentCodec {

    private static final int MAGIC = 0x53485244;
    private static final byte FORMAT_VERSION = 1;
    private static final int HEADER_BYTES = 30;
    private static final int NOBODY_ON_THE_WIRE = 0xFFFF;

    static byte[] encode(Assignment assignment) {
        int shards = assignment.shardCount().value();
        List<byte[]> zones = new ArrayList<>();
        int size = HEADER_BYTES + 2;
        for (Member member : assignment.members()) {
            byte[] zone = member.zone().getBytes(StandardCharsets.UTF_8);
            zones.add(zone);
            size += 5 + zone.length;
        }
        for (int shard = 0; shard < shards; shard++) {
            size += 5 + 2 * assignment.standbys(shard).length;
        }
        ByteBuffer out = ByteBuffer.allocate(size);
        out.putInt(MAGIC);
        out.put(FORMAT_VERSION);
        out.put((byte) (assignment.handover().ordinal() + 1));
        out.putInt((int) assignment.leaseMillis());
        out.putLong(assignment.epoch().term());
        out.putLong(assignment.epoch().version());
        out.putInt(shards);
        out.putShort((short) assignment.members().size());
        for (int i = 0; i < zones.size(); i++) {
            Member member = assignment.members().get(i);
            out.putShort((short) member.id()).putShort((short) member.weight()).put((byte) zones.get(i).length)
                    .put(zones.get(i));
        }
        for (int shard = 0; shard < shards; shard++) {
            out.putShort(node(assignment.owner(shard).orElse(Assignment.NOBODY)));
            out.putShort(node(assignment.releasing(shard).orElse(Assignment.NOBODY)));
            int[] standbys = assignment.standbys(shard);
            out.put((byte) standbys.length);
            for (int standby : standbys) {
                out.putShort(node(standby));
            }
        }
        return out.array();
    }

    /**
     * @throws IllegalArgumentException for anything that is not a well-formed assignment, with the reason
     */
    static Assignment decode(byte[] bytes) {
        ByteBuffer in = ByteBuffer.wrap(bytes);
        try {
            if (in.getInt() != MAGIC) {
                throw new IllegalArgumentException("not a shardos assignment");
            }
            byte format = in.get();
            if (format != FORMAT_VERSION) {
                throw new IllegalArgumentException("assignment format " + format + " is not supported");
            }
            int handoverCode = in.get() & 0xFF;
            if (handoverCode < 1 || handoverCode > Handover.values().length) {
                throw new IllegalArgumentException("handover " + handoverCode + " is not known");
            }
            long leaseMillis = in.getInt() & 0xFFFF_FFFFL;
            Epoch epoch = Epoch.of(in.getLong(), in.getLong());
            ShardCount count = ShardCount.of(in.getInt());
            Assignment.Builder builder = Assignment.builder(epoch, count)
                    .handover(Handover.values()[handoverCode - 1], leaseMillis)
                    .members(readMembers(in));
            for (int shard = 0; shard < count.value(); shard++) {
                int owner = in.getShort() & 0xFFFF;
                int releasing = in.getShort() & 0xFFFF;
                int standbyCount = in.get() & 0xFF;
                if (owner != NOBODY_ON_THE_WIRE) {
                    builder.owner(shard, owner);
                }
                if (releasing != NOBODY_ON_THE_WIRE) {
                    builder.releasing(shard, releasing);
                }
                if (standbyCount > Assignment.MAX_STANDBYS) {
                    throw new IllegalArgumentException("shard " + shard + " claims " + standbyCount + " standbys");
                }
                int[] standbys = new int[standbyCount];
                for (int i = 0; i < standbyCount; i++) {
                    standbys[i] = in.getShort() & 0xFFFF;
                }
                builder.standbys(shard, standbys);
            }
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(in.remaining() + " bytes after the last shard");
            }
            return builder.build();
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("assignment truncated at byte " + in.position(), truncated);
        }
    }

    private static List<Member> readMembers(ByteBuffer in) {
        int count = in.getShort() & 0xFFFF;
        if (count > Assignment.MAX_NODE_ID + 1 || count * 6 > in.remaining()) {
            throw new IllegalArgumentException("assignment claims " + count + " members");
        }
        List<Member> members = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int id = in.getShort() & 0xFFFF;
            int weight = in.getShort() & 0xFFFF;
            byte[] zone = new byte[in.get() & 0xFF];
            in.get(zone);
            members.add(Member.of(id, weight, utf8(zone)));
        }
        return members;
    }

    private static String utf8(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException malformed) {
            throw new IllegalArgumentException("a zone is not valid UTF-8", malformed);
        }
    }

    private static short node(int node) {
        return (short) (node == Assignment.NOBODY ? NOBODY_ON_THE_WIRE : node);
    }
}
