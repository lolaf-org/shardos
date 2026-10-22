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
import java.util.Arrays;

import lombok.Value;
import lombok.experimental.UtilityClass;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.ShardCount;

/**
 * The messages inside a transport's bytes, before signing.
 *
 * <pre>
 * request  version u8, kind u8, sender u16, then:
 *            FETCH, HELD   nothing
 *            HELLO         nonce u64
 *            RENEW         session u64, sequence u64, held u8 (0 none, 1 an epoch), term u64, version u64, declared
 *            RELEASE       session u64, sequence u64, term u64, version u64, count u16, then a u16 per shard
 *            ANNOUNCE      session u64, sequence u64, declared
 *          declared is the sender's weight u16, zone length u8, then the zone in UTF-8
 * answer   version u8, kind u8, then:
 *            ASSIGNMENT    the assignment's bytes
 *            SESSION       nonce u64, session u64
 *            RENEWED, PENDING   session u64, sequence u64, confirmed ago u64 (nanoseconds)
 *            STALE, RELEASED, ANNOUNCED   session u64, sequence u64
 *            NONE_YET, NOT_LEADER, REFUSED   nothing
 * </pre>
 *
 * <p>An answer that belongs to a request echoes what identifies it, the HELLO nonce or the session and sequence, so a
 * replayed answer cannot pass for the one awaited.
 *
 * <p>A lease-bearing answer says how long ago the leader's own leadership was last confirmed, and the node shortens its
 * lease by that much, so no follower's lease outlasts its leader's.
 */
@UtilityClass
class Protocol {

    static final byte VERSION = 1;

    enum Kind {
        FETCH, HELLO, ASSIGNMENT, NONE_YET, NOT_LEADER, SESSION, REFUSED, HELD, RENEW, RENEWED, STALE, RELEASE, RELEASED,
        /**
         * A leader still catching up: an unbroken lease continues over the shards it already covered, a lapsed one is
         * not revived.
         */
        PENDING, ANNOUNCE, ANNOUNCED;

        static Kind of(byte code) {
            Kind[] kinds = values();
            if (code < 1 || code > kinds.length) {
                throw new IllegalArgumentException("unknown message kind " + code);
            }
            return kinds[code - 1];
        }

        byte code() {
            return (byte) (ordinal() + 1);
        }
    }

    @Value
    static class Request {
        Kind kind;
        int sender;
        long nonce;
        long session;
        long sequence;
        /**
         * The epoch the sender holds (RENEW, possibly null) or releases under (RELEASE).
         */
        Epoch epoch;
        int[] shards;
        /**
         * The sender's own weight and zone (RENEW, ANNOUNCE), null otherwise.
         */
        Member declared;
    }

    @Value
    static class Answer {
        Kind kind;
        long nonce;
        long session;
        long sequence;
        long confirmedAgoNanos;
        byte[] payload;
    }

    static byte[] fetch(int sender) {
        return header(4, Kind.FETCH, sender).array();
    }

    static byte[] held(int sender) {
        return header(4, Kind.HELD, sender).array();
    }

    static byte[] hello(int sender, long nonce) {
        return header(12, Kind.HELLO, sender).putLong(nonce).array();
    }

    static byte[] renew(int sender, long session, long sequence, Epoch held, Member declared) {
        byte[] zone = declared.zone().getBytes(StandardCharsets.UTF_8);
        ByteBuffer out = header(40 + zone.length, Kind.RENEW, sender).putLong(session).putLong(sequence);
        out.put((byte) (held == null ? 0 : 1));
        out.putLong(held == null ? 0 : held.term()).putLong(held == null ? 0 : held.version());
        putDeclared(out, declared.weight(), zone);
        return out.array();
    }

    static byte[] announce(int sender, long session, long sequence, Member declared) {
        byte[] zone = declared.zone().getBytes(StandardCharsets.UTF_8);
        ByteBuffer out = header(23 + zone.length, Kind.ANNOUNCE, sender).putLong(session).putLong(sequence);
        putDeclared(out, declared.weight(), zone);
        return out.array();
    }

    static byte[] release(int sender, long session, long sequence, Epoch epoch, int[] shards) {
        ByteBuffer out = header(38 + 2 * shards.length, Kind.RELEASE, sender).putLong(session).putLong(sequence);
        out.putLong(epoch.term()).putLong(epoch.version()).putShort((short) shards.length);
        for (int shard : shards) {
            out.putShort((short) shard);
        }
        return out.array();
    }

    static byte[] assignment(byte[] assignment) {
        ByteBuffer out = ByteBuffer.allocate(2 + assignment.length);
        out.put(VERSION).put(Kind.ASSIGNMENT.code()).put(assignment);
        return out.array();
    }

    static byte[] session(long nonce, long session) {
        ByteBuffer out = ByteBuffer.allocate(18);
        out.put(VERSION).put(Kind.SESSION.code()).putLong(nonce).putLong(session);
        return out.array();
    }

    /**
     * RENEWED or PENDING, echoing the renewal they answer.
     */
    static byte[] lease(Kind kind, long session, long sequence, long confirmedAgoNanos) {
        ByteBuffer out = ByteBuffer.allocate(26);
        out.put(VERSION).put(kind.code()).putLong(session).putLong(sequence).putLong(confirmedAgoNanos);
        return out.array();
    }

    /**
     * STALE, RELEASED or ANNOUNCED, echoing the request they answer.
     */
    static byte[] echo(Kind kind, long session, long sequence) {
        ByteBuffer out = ByteBuffer.allocate(18);
        out.put(VERSION).put(kind.code()).putLong(session).putLong(sequence);
        return out.array();
    }

    static byte[] bare(Kind kind) {
        return new byte[] {VERSION, kind.code()};
    }

    static Request readRequest(byte[] bytes) {
        ByteBuffer in = open(bytes);
        try {
            Kind kind = Kind.of(in.get());
            int sender = in.getShort() & 0xFFFF;
            Request request;
            switch (kind) {
                case FETCH:
                case HELD:
                    request = new Request(kind, sender, 0, 0, 0, null, new int[0], null);
                    break;
                case HELLO:
                    request = new Request(kind, sender, in.getLong(), 0, 0, null, new int[0], null);
                    break;
                case RENEW: {
                    long session = in.getLong();
                    long sequence = in.getLong();
                    boolean hasEpoch = in.get() != 0;
                    long term = in.getLong();
                    long version = in.getLong();
                    request = new Request(kind, sender, 0, session, sequence,
                            hasEpoch ? Epoch.of(term, version) : null, new int[0], readDeclared(in, sender));
                    break;
                }
                case ANNOUNCE: {
                    long session = in.getLong();
                    long sequence = in.getLong();
                    request = new Request(kind, sender, 0, session, sequence, null, new int[0],
                            readDeclared(in, sender));
                    break;
                }
                case RELEASE: {
                    long session = in.getLong();
                    long sequence = in.getLong();
                    Epoch epoch = Epoch.of(in.getLong(), in.getLong());
                    int count = in.getShort() & 0xFFFF;
                    if (count > ShardCount.MAX || count * 2 > in.remaining()) {
                        throw new IllegalArgumentException("release claims " + count + " shards");
                    }
                    int[] shards = new int[count];
                    for (int i = 0; i < count; i++) {
                        shards[i] = in.getShort() & 0xFFFF;
                    }
                    request = new Request(kind, sender, 0, session, sequence, epoch, shards, null);
                    break;
                }
                default:
                    throw new IllegalArgumentException(kind + " is not a request");
            }
            requireEnd(in);
            return request;
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("request truncated", truncated);
        }
    }

    static Answer readAnswer(byte[] bytes) {
        ByteBuffer in = open(bytes);
        try {
            Kind kind = Kind.of(in.get());
            Answer answer;
            switch (kind) {
                case ASSIGNMENT:
                    return new Answer(kind, 0, 0, 0, 0, Arrays.copyOfRange(bytes, 2, bytes.length));
                case SESSION:
                    answer = new Answer(kind, in.getLong(), in.getLong(), 0, 0, new byte[0]);
                    break;
                case RENEWED:
                case PENDING:
                    answer = new Answer(kind, 0, in.getLong(), in.getLong(), in.getLong(), new byte[0]);
                    break;
                case STALE:
                case RELEASED:
                case ANNOUNCED:
                    answer = new Answer(kind, 0, in.getLong(), in.getLong(), 0, new byte[0]);
                    break;
                case NONE_YET:
                case NOT_LEADER:
                case REFUSED:
                    answer = new Answer(kind, 0, 0, 0, 0, new byte[0]);
                    break;
                default:
                    throw new IllegalArgumentException(kind + " is not an answer");
            }
            requireEnd(in);
            return answer;
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("answer truncated", truncated);
        }
    }

    private static void putDeclared(ByteBuffer out, int weight, byte[] zone) {
        out.putShort((short) weight).put((byte) zone.length).put(zone);
    }

    private static Member readDeclared(ByteBuffer in, int sender) {
        int weight = in.getShort() & 0xFFFF;
        byte[] zone = new byte[in.get() & 0xFF];
        in.get(zone);
        try {
            return Member.of(sender, weight, StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(zone)).toString());
        } catch (CharacterCodingException malformed) {
            throw new IllegalArgumentException("a zone is not valid UTF-8", malformed);
        }
    }

    private static ByteBuffer header(int size, Kind kind, int sender) {
        ByteBuffer out = ByteBuffer.allocate(size);
        out.put(VERSION).put(kind.code()).putShort((short) sender);
        return out;
    }

    private static ByteBuffer open(byte[] bytes) {
        ByteBuffer in = ByteBuffer.wrap(bytes);
        if (bytes.length < 2) {
            throw new IllegalArgumentException("message too short");
        }
        byte version = in.get();
        if (version != VERSION) {
            throw new IllegalArgumentException("protocol version " + version + " is not supported");
        }
        return in;
    }

    private static void requireEnd(ByteBuffer in) {
        if (in.hasRemaining()) {
            throw new IllegalArgumentException(in.remaining() + " unexpected bytes at the end");
        }
    }
}
