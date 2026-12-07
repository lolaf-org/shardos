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
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Tags with an HMAC. A {@link Mac} is made per call, which is cheap on a path taken once per publication and keeps
 * this thread-safe.
 */
final class HmacAuthenticator implements Authenticator {

    /**
     * 128 bits. A tag is the whole of what stops a forged assignment, and no standard {@code Mac} is shorter.
     */
    private static final int MIN_TAG_BYTES = 16;

    private final String algorithm;
    private final List<byte[]> secrets;
    private final int tagBytes;

    HmacAuthenticator(String algorithm, List<byte[]> secrets) {
        if (secrets.isEmpty()) {
            throw new IllegalArgumentException("at least one secret is required; use disabled() for none");
        }
        if (secrets.stream().anyMatch(secret -> secret.length == 0)) {
            throw new IllegalArgumentException("a secret must not be empty");
        }
        this.algorithm = algorithm;
        this.secrets = secrets.stream().map(byte[]::clone).collect(Collectors.toUnmodifiableList());
        this.tagBytes = newMac(secrets.get(0)).getMacLength();
        if (tagBytes < MIN_TAG_BYTES) {
            throw new IllegalArgumentException(algorithm + " makes a " + tagBytes + "-byte tag, under the "
                    + MIN_TAG_BYTES + " bytes required");
        }
    }

    @Override
    public byte[] sign(byte[] message) {
        byte[] signed = Arrays.copyOf(message, message.length + tagBytes);
        byte[] tag = newMac(secrets.get(0)).doFinal(message);
        System.arraycopy(tag, 0, signed, message.length, tagBytes);
        return signed;
    }

    @Override
    public byte[] verify(byte[] signed) {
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
        } catch (GeneralSecurityException unsupported) {
            throw new IllegalArgumentException("cannot authenticate with " + algorithm, unsupported);
        }
    }
}
