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
import java.util.Arrays;

import lombok.Builder;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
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

    private static final int ANSWER_HEADER_BYTES = 2 * Byte.BYTES;
    private static final int REQUEST_HEADER_BYTES = ANSWER_HEADER_BYTES + Short.BYTES;
    private static final int SESSION_BYTES = 2 * Long.BYTES;
    private static final int EPOCH_BYTES = 2 * Long.BYTES;
    private static final byte[] NO_PAYLOAD = new byte[0];

    private interface Coded {
        byte code();
    }

    /**
     * The codes are the wire's and never change; a new kind takes the next free one, across both enums.
     */
    @Getter
    @RequiredArgsConstructor
    enum RequestKind implements Coded {
        FETCH((byte) 1), HELLO((byte) 2), HELD((byte) 8), RENEW((byte) 9), RELEASE((byte) 12), ANNOUNCE((byte) 15);

        private final byte code;

        static RequestKind of(byte code) {
            return kindOf(values(), code, "request");
        }
    }

    @Getter
    @RequiredArgsConstructor
    enum AnswerKind implements Coded {
        ASSIGNMENT((byte) 3), NONE_YET((byte) 4), NOT_LEADER((byte) 5), SESSION((byte) 6), REFUSED((byte) 7),
        RENEWED((byte) 10), STALE((byte) 11), RELEASED((byte) 13),
        /**
         * A leader still catching up: an unbroken lease continues over the shards it already covered, a lapsed one is
         * not revived.
         */
        PENDING((byte) 14), ANNOUNCED((byte) 16);

        private final byte code;

        static AnswerKind of(byte code) {
            return kindOf(values(), code, "answer");
        }
    }

    @Value
    @Builder
    static class Request {
        RequestKind kind;
        int sender;
        long nonce;
        long session;
        long sequence;
        /**
         * The epoch the sender holds (RENEW, possibly null) or releases under (RELEASE).
         */
        Epoch epoch;
        @Builder.Default
        int[] shards = Shards.NONE;
        /**
         * The sender's own weight and zone (RENEW, ANNOUNCE), null otherwise.
         */
        Member declared;
    }

    @Value
    @Builder
    static class Answer {
        AnswerKind kind;
        long nonce;
        long session;
        long sequence;
        long confirmedAgoNanos;
        @Builder.Default
        byte[] payload = NO_PAYLOAD;
    }

    static byte[] fetch(int sender) {
        return request(RequestKind.FETCH, sender, 0).array();
    }

    static byte[] held(int sender) {
        return request(RequestKind.HELD, sender, 0).array();
    }

    static byte[] hello(int sender, long nonce) {
        return request(RequestKind.HELLO, sender, Long.BYTES).putLong(nonce).array();
    }

    static byte[] renew(int sender, long session, long sequence, Epoch held, Member declared) {
        byte[] zone = Wire.zoneBytes(declared);
        ByteBuffer out = sessionRequest(RequestKind.RENEW, sender, session, sequence,
                Byte.BYTES + EPOCH_BYTES + Wire.ATTRIBUTES_BYTES + zone.length);
        out.put((byte) (held == null ? 0 : 1));
        out.putLong(held == null ? 0 : held.term()).putLong(held == null ? 0 : held.version());
        Wire.putAttributes(out, declared, zone);
        return out.array();
    }

    static byte[] announce(int sender, long session, long sequence, Member declared) {
        byte[] zone = Wire.zoneBytes(declared);
        ByteBuffer out = sessionRequest(RequestKind.ANNOUNCE, sender, session, sequence,
                Wire.ATTRIBUTES_BYTES + zone.length);
        Wire.putAttributes(out, declared, zone);
        return out.array();
    }

    static byte[] release(int sender, long session, long sequence, Epoch epoch, int[] shards) {
        ByteBuffer out = sessionRequest(RequestKind.RELEASE, sender, session, sequence,
                EPOCH_BYTES + Short.BYTES + Short.BYTES * shards.length);
        out.putLong(epoch.term()).putLong(epoch.version()).putShort((short) shards.length);
        for (int shard : shards) {
            out.putShort((short) shard);
        }
        return out.array();
    }

    static byte[] assignment(byte[] assignment) {
        return answer(AnswerKind.ASSIGNMENT, assignment.length).put(assignment).array();
    }

    static byte[] session(long nonce, long session) {
        return answer(AnswerKind.SESSION, 2 * Long.BYTES).putLong(nonce).putLong(session).array();
    }

    /**
     * RENEWED or PENDING, echoing the renewal they answer.
     */
    static byte[] lease(AnswerKind kind, long session, long sequence, long confirmedAgoNanos) {
        return answer(kind, SESSION_BYTES + Long.BYTES).putLong(session).putLong(sequence).putLong(confirmedAgoNanos)
                .array();
    }

    /**
     * STALE, RELEASED or ANNOUNCED, echoing the request they answer.
     */
    static byte[] echo(AnswerKind kind, long session, long sequence) {
        return answer(kind, SESSION_BYTES).putLong(session).putLong(sequence).array();
    }

    static byte[] bare(AnswerKind kind) {
        return answer(kind, 0).array();
    }

    static Request readRequest(byte[] bytes) {
        ByteBuffer in = open(bytes);
        try {
            RequestKind kind = RequestKind.of(in.get());
            int sender = Wire.unsignedShort(in);
            Request.RequestBuilder request = Request.builder().kind(kind).sender(sender);
            switch (kind) {
                case HELLO:
                    request.nonce(in.getLong());
                    break;
                case RENEW:
                    request.session(in.getLong()).sequence(in.getLong()).epoch(readHeldEpoch(in))
                            .declared(Wire.readMember(in, sender));
                    break;
                case ANNOUNCE:
                    request.session(in.getLong()).sequence(in.getLong()).declared(Wire.readMember(in, sender));
                    break;
                case RELEASE:
                    request.session(in.getLong()).sequence(in.getLong()).epoch(Epoch.of(in.getLong(), in.getLong()))
                            .shards(readShards(in));
                    break;
                default:
                    break;
            }
            requireEnd(in);
            return request.build();
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("request truncated", truncated);
        }
    }

    static Answer readAnswer(byte[] bytes) {
        ByteBuffer in = open(bytes);
        try {
            AnswerKind kind = AnswerKind.of(in.get());
            Answer.AnswerBuilder answer = Answer.builder().kind(kind);
            switch (kind) {
                case ASSIGNMENT:
                    return answer.payload(Arrays.copyOfRange(bytes, ANSWER_HEADER_BYTES, bytes.length)).build();
                case SESSION:
                    answer.nonce(in.getLong()).session(in.getLong());
                    break;
                case RENEWED:
                case PENDING:
                    answer.session(in.getLong()).sequence(in.getLong()).confirmedAgoNanos(in.getLong());
                    break;
                case STALE:
                case RELEASED:
                case ANNOUNCED:
                    answer.session(in.getLong()).sequence(in.getLong());
                    break;
                default:
                    break;
            }
            requireEnd(in);
            return answer.build();
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("answer truncated", truncated);
        }
    }

    private static <K extends Coded> K kindOf(K[] kinds, byte code, String what) {
        for (K kind : kinds) {
            if (kind.code() == code) {
                return kind;
            }
        }
        throw new IllegalArgumentException("unknown " + what + " kind " + code);
    }

    private static Epoch readHeldEpoch(ByteBuffer in) {
        boolean held = in.get() != 0;
        long term = in.getLong();
        long version = in.getLong();
        return held ? Epoch.of(term, version) : null;
    }

    private static int[] readShards(ByteBuffer in) {
        int count = Wire.unsignedShort(in);
        if (count > ShardCount.MAX || count * Short.BYTES > in.remaining()) {
            throw new IllegalArgumentException("release claims " + count + " shards");
        }
        int[] shards = new int[count];
        for (int i = 0; i < count; i++) {
            shards[i] = Wire.unsignedShort(in);
        }
        return shards;
    }

    private static ByteBuffer request(RequestKind kind, int sender, int bodyBytes) {
        return ByteBuffer.allocate(REQUEST_HEADER_BYTES + bodyBytes).put(VERSION).put(kind.code()).putShort((short) sender);
    }

    private static ByteBuffer sessionRequest(RequestKind kind, int sender, long session, long sequence, int bodyBytes) {
        return request(kind, sender, SESSION_BYTES + bodyBytes).putLong(session).putLong(sequence);
    }

    private static ByteBuffer answer(AnswerKind kind, int bodyBytes) {
        return ByteBuffer.allocate(ANSWER_HEADER_BYTES + bodyBytes).put(VERSION).put(kind.code());
    }

    private static ByteBuffer open(byte[] bytes) {
        ByteBuffer in = ByteBuffer.wrap(bytes);
        if (bytes.length < ANSWER_HEADER_BYTES) {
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
