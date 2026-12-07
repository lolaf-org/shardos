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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

import lombok.experimental.UtilityClass;
import org.lolaf.shardos.api.Member;

/**
 * What the messages and the assignment's bytes share: unsigned reads, and a member's weight and zone, written as
 * weight u16, zone length u8, then the zone in UTF-8.
 */
@UtilityClass
class Wire {

    /**
     * The weight and the zone's length, before the zone itself.
     */
    static final int ATTRIBUTES_BYTES = Short.BYTES + Byte.BYTES;

    static int unsignedByte(ByteBuffer in) {
        return in.get() & 0xFF;
    }

    static int unsignedShort(ByteBuffer in) {
        return in.getShort() & 0xFFFF;
    }

    static byte[] zoneBytes(Member member) {
        return member.zone().getBytes(StandardCharsets.UTF_8);
    }

    static void putAttributes(ByteBuffer out, Member member, byte[] zone) {
        out.putShort((short) member.weight()).put((byte) zone.length).put(zone);
    }

    /**
     * @throws IllegalArgumentException when the zone is not valid UTF-8, or the member is out of range
     */
    static Member readMember(ByteBuffer in, int id) {
        int weight = unsignedShort(in);
        byte[] zone = new byte[unsignedByte(in)];
        in.get(zone);
        try {
            return Member.of(id, weight, StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(zone)).toString());
        } catch (CharacterCodingException malformed) {
            throw new IllegalArgumentException("a zone is not valid UTF-8", malformed);
        }
    }
}
