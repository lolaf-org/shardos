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

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import lombok.Value;
import lombok.experimental.UtilityClass;

/**
 * The messages inside a transport's bytes, before signing.
 *
 * <pre>
 * request  version u8, kind u8, sender u16, then: FETCH nothing; HELLO a u64 nonce
 * answer   version u8, kind u8, then: ASSIGNMENT the assignment's bytes; SESSION the u64 nonce, then the u64 session;
 *          NONE_YET, NOT_LEADER and REFUSED nothing
 * </pre>
 *
 * <p>The HELLO nonce is echoed so a follower knows the session it is given answers its own HELLO, not a replayed one.
 */
@UtilityClass
class Protocol {

    static final byte VERSION = 1;

    enum Kind {
        FETCH, HELLO, ASSIGNMENT, NONE_YET, NOT_LEADER, SESSION, REFUSED;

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
    }

    @Value
    static class Answer {
        Kind kind;
        long nonce;
        long session;
        byte[] payload;
    }

    static byte[] fetch(int sender) {
        return request(Kind.FETCH, sender).array();
    }

    static byte[] hello(int sender, long nonce) {
        ByteBuffer out = request(Kind.HELLO, sender);
        out.putLong(nonce);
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

    static byte[] bare(Kind kind) {
        return new byte[] {VERSION, kind.code()};
    }

    static Request readRequest(byte[] bytes) {
        ByteBuffer in = open(bytes);
        try {
            Kind kind = Kind.of(in.get());
            int sender = in.getShort() & 0xFFFF;
            long nonce = 0;
            if (kind == Kind.HELLO) {
                nonce = in.getLong();
            } else if (kind != Kind.FETCH) {
                throw new IllegalArgumentException(kind + " is not a request");
            }
            requireEnd(in);
            return new Request(kind, sender, nonce);
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("request truncated", truncated);
        }
    }

    static Answer readAnswer(byte[] bytes) {
        ByteBuffer in = open(bytes);
        try {
            Kind kind = Kind.of(in.get());
            switch (kind) {
                case ASSIGNMENT:
                    return new Answer(kind, 0, 0, Arrays.copyOfRange(bytes, 2, bytes.length));
                case SESSION: {
                    long nonce = in.getLong();
                    long session = in.getLong();
                    requireEnd(in);
                    return new Answer(kind, nonce, session, new byte[0]);
                }
                case NONE_YET:
                case NOT_LEADER:
                case REFUSED:
                    requireEnd(in);
                    return new Answer(kind, 0, 0, new byte[0]);
                default:
                    throw new IllegalArgumentException(kind + " is not an answer");
            }
        } catch (BufferUnderflowException truncated) {
            throw new IllegalArgumentException("answer truncated", truncated);
        }
    }

    private static ByteBuffer request(Kind kind, int sender) {
        ByteBuffer out = ByteBuffer.allocate(kind == Kind.HELLO ? 12 : 4);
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
