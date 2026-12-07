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

import java.util.List;

/**
 * Appends and checks the tag that proves bytes came from a node holding the cluster's secret, so a transport needs no
 * TLS to be safe against a forged assignment.
 *
 * <p>As in primos, nothing in the bytes says whether they are tagged or with which algorithm: both are local policy
 * every node shares, so there is nothing for an attacker to clear or downgrade. It authenticates and does not encrypt.
 * Replaying old tagged bytes buys nothing either, because the epoch they carry is checked against the one the node
 * was told about.
 *
 * <p>Thread-safe.
 */
interface Authenticator {

    /**
     * The message with its tag appended.
     */
    byte[] sign(byte[] message);

    /**
     * The message without its tag.
     *
     * @throws IllegalArgumentException when no secret here produced the tag, which is also what a wrong secret, a
     *                                  different algorithm or untagged bytes look like
     */
    byte[] verify(byte[] signed);

    /**
     * No authentication: for a trusted network only, and never the default an application is steered to.
     */
    static Authenticator disabled() {
        return new Authenticator() {
            @Override
            public byte[] sign(byte[] message) {
                return message.clone();
            }

            @Override
            public byte[] verify(byte[] signed) {
                return signed.clone();
            }
        };
    }

    /**
     * @param secrets the first signs and any verifies, so a secret is rotated by adding the new one first, rolling the
     *                nodes, then removing the old one
     */
    static Authenticator hmac(String algorithm, List<byte[]> secrets) {
        return new HmacAuthenticator(algorithm, secrets);
    }
}
