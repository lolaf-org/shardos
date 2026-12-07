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
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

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
    private static final byte FENCED = 1;
    private static final byte ACKNOWLEDGED = 2;
    private static final int HEADER_BYTES = 32;
    private static final int MEMBER_BYTES = Short.BYTES + Wire.ATTRIBUTES_BYTES;
    private static final int SHORTEST_ZONE_BYTES = 1;
    private static final int SHARD_BYTES = 2 * Short.BYTES + Byte.BYTES;
    private static final int NOBODY_ON_THE_WIRE = 0xFFFF;

    static byte[] encode(Assignment assignment) {
        ShardCount shardCount = assignment.shardCount();
        List<Member> members = assignment.members();
        List<byte[]> zones = members.stream().map(Wire::zoneBytes).collect(Collectors.toList());
        int size = HEADER_BYTES
                + zones.stream().mapToInt(zone -> MEMBER_BYTES + zone.length).sum()
                + shardCount.shards().map(shard -> SHARD_BYTES + Short.BYTES * assignment.standbys(shard).length).sum();
        ByteBuffer out = ByteBuffer.allocate(size);
        out.putInt(MAGIC);
        out.put(FORMAT_VERSION);
        out.put(assignment.handover() == Handover.FENCED ? FENCED : ACKNOWLEDGED);
        out.putInt((int) assignment.leaseMillis());
        out.putLong(assignment.epoch().term());
        out.putLong(assignment.epoch().version());
        out.putInt(shardCount.value());
        out.putShort((short) members.size());
        for (int i = 0; i < members.size(); i++) {
            out.putShort((short) members.get(i).id());
            Wire.putAttributes(out, members.get(i), zones.get(i));
        }
        shardCount.shards().forEach(shard -> {
            out.putShort(toWire(assignment.owner(shard).orElse(Assignment.NOBODY)));
            out.putShort(toWire(assignment.releasing(shard).orElse(Assignment.NOBODY)));
            int[] standbys = assignment.standbys(shard);
            out.put((byte) standbys.length);
            for (int standby : standbys) {
                out.putShort(toWire(standby));
            }
        });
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
            Handover handover = readHandover(in);
            long leaseMillis = Integer.toUnsignedLong(in.getInt());
            Epoch epoch = Epoch.of(in.getLong(), in.getLong());
            ShardCount shardCount = ShardCount.of(in.getInt());
            Assignment.Builder builder = Assignment.builder(epoch, shardCount)
                    .handover(handover, leaseMillis)
                    .members(readMembers(in));
            shardCount.shards().forEach(shard -> readShard(in, shard, builder));
            if (in.hasRemaining()) {
                throw new IllegalArgumentException(in.remaining() + " bytes after the last shard");
            }
            return builder.build();
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("assignment truncated at byte " + in.position(), truncated);
        }
    }

    private static Handover readHandover(ByteBuffer in) {
        int code = Wire.unsignedByte(in);
        switch (code) {
            case FENCED:
                return Handover.FENCED;
            case ACKNOWLEDGED:
                return Handover.ACKNOWLEDGED;
            default:
                throw new IllegalArgumentException("handover " + code + " is not known");
        }
    }

    private static List<Member> readMembers(ByteBuffer in) {
        int count = Wire.unsignedShort(in);
        if (count > Assignment.MAX_NODE_ID + 1 || count * (MEMBER_BYTES + SHORTEST_ZONE_BYTES) > in.remaining()) {
            throw new IllegalArgumentException("assignment claims " + count + " members");
        }
        List<Member> members = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            members.add(Wire.readMember(in, Wire.unsignedShort(in)));
        }
        return members;
    }

    private static void readShard(ByteBuffer in, int shard, Assignment.Builder builder) {
        int owner = Wire.unsignedShort(in);
        int releasing = Wire.unsignedShort(in);
        int standbyCount = Wire.unsignedByte(in);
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
            standbys[i] = Wire.unsignedShort(in);
        }
        builder.standbys(shard, standbys);
    }

    private static short toWire(int nodeId) {
        return (short) (nodeId == Assignment.NOBODY ? NOBODY_ON_THE_WIRE : nodeId);
    }
}
