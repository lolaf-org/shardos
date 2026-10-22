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

import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Appends and checks the tag that proves bytes came from a node holding the cluster's secret, so a transport needs no
 * TLS to be safe against a forged assignment.
 *
 * <p>As in primos, nothing in the bytes says whether they are tagged or with which algorithm: both are local policy
 * every node shares, so there is nothing for an attacker to clear or downgrade. It authenticates and does not encrypt.
 * Replaying old tagged bytes buys nothing either, because the epoch they carry is checked against the one the node
 * was told about.
 *
 * <p>Thread-safe: a {@link Mac} is made per call, which costs microseconds on a path taken once per publication.
 */
final class Authenticator {

    /**
     * 128 bits. A tag is the whole of what stops a forged assignment, and no standard {@code Mac} is shorter.
     */
    static final int MIN_TAG_BYTES = 16;

    private final String algorithm;
    private final List<byte[]> secrets;
    private final int tagBytes;

    private Authenticator(String algorithm, List<byte[]> secrets) {
        this.algorithm = algorithm;
        this.secrets = secrets;
        this.tagBytes = secrets.isEmpty() ? 0 : newMac(secrets.get(0)).getMacLength();
        if (!secrets.isEmpty() && tagBytes < MIN_TAG_BYTES) {
            throw new IllegalArgumentException(algorithm + " makes a " + tagBytes + "-byte tag, under the "
                    + MIN_TAG_BYTES + " bytes required");
        }
    }

    /**
     * No authentication: for a trusted network only, and never the default an application is steered to.
     */
    static Authenticator disabled() {
        return new Authenticator(null, List.of());
    }

    /**
     * @param secrets the first signs and any verifies, so a secret is rotated by adding the new one first, rolling the
     *                nodes, then removing the old one
     */
    static Authenticator hmac(String algorithm, List<byte[]> secrets) {
        if (secrets.isEmpty()) {
            throw new IllegalArgumentException("at least one secret is required; use disabled() for none");
        }
        List<byte[]> copies = new ArrayList<>();
        for (byte[] secret : secrets) {
            if (secret.length == 0) {
                throw new IllegalArgumentException("a secret must not be empty");
            }
            copies.add(secret.clone());
        }
        return new Authenticator(algorithm, List.copyOf(copies));
    }

    static Authenticator hmacSha256(byte[] secret) {
        return hmac("HmacSHA256", List.of(secret));
    }

    int tagBytes() {
        return tagBytes;
    }

    /**
     * The message with its tag appended.
     */
    byte[] sign(byte[] message) {
        if (secrets.isEmpty()) {
            return message.clone();
        }
        byte[] signed = Arrays.copyOf(message, message.length + tagBytes);
        byte[] tag = newMac(secrets.get(0)).doFinal(message);
        System.arraycopy(tag, 0, signed, message.length, tagBytes);
        return signed;
    }

    /**
     * The message without its tag.
     *
     * @throws IllegalArgumentException when no secret here produced the tag, which is also what a wrong secret, a
     *                                  different algorithm or untagged bytes look like
     */
    byte[] verify(byte[] signed) {
        if (secrets.isEmpty()) {
            return signed.clone();
        }
        if (signed.length < tagBytes) {
            throw new IllegalArgumentException("authentication failed: shorter than its tag");
        }
        byte[] message = Arrays.copyOf(signed, signed.length - tagBytes);
        byte[] tag = Arrays.copyOfRange(signed, message.length, signed.length);
        for (byte[] secret : secrets) {
            if (MessageDigest.isEqual(tag, newMac(secret).doFinal(message))) {
                return message;
            }
        }
        throw new IllegalArgumentException("authentication failed: no configured secret produced this tag");
    }

    private Mac newMac(byte[] secret) {
        try {
            Mac mac = Mac.getInstance(algorithm);
            mac.init(new SecretKeySpec(secret, algorithm));
            return mac;
        } catch (GeneralSecurityException e) {
            throw new IllegalArgumentException("cannot authenticate with " + algorithm, e);
        }
    }
}
