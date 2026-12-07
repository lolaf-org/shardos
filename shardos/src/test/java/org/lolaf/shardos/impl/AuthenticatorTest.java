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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.ShardCount;

class AuthenticatorTest {

    private static final byte[] OLD = "the-old-cluster-secret".getBytes(StandardCharsets.UTF_8);
    private static final byte[] NEW = "the-new-cluster-secret".getBytes(StandardCharsets.UTF_8);

    private final byte[] assignment = AssignmentCodec.encode(
            Assignment.builder(Epoch.of(4, 1), ShardCount.of(8)).owner(0, 1).owner(1, 2).build());

    @Test
    void signed_bytes_verify_back_to_the_message() {
        Authenticator auth = Authenticator.hmac("HmacSHA256", List.of(NEW));

        byte[] signed = auth.sign(assignment);

        assertThat(signed).hasSize(assignment.length + 32);
        assertThat(auth.verify(signed)).isEqualTo(assignment);
        assertThat(AssignmentCodec.decode(auth.verify(signed)).owner(1)).hasValue(2);
    }

    @Test
    void changing_any_byte_fails_verification() {
        Authenticator auth = Authenticator.hmac("HmacSHA256", List.of(NEW));
        byte[] signed = auth.sign(assignment);

        for (int i = 0; i < signed.length; i++) {
            byte[] tampered = signed.clone();
            tampered[i] ^= 0x01;
            assertThatThrownBy(() -> auth.verify(tampered))
                    .as("byte %s", i)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("authentication failed");
        }
    }

    @Test
    void a_different_secret_or_algorithm_fails_verification() {
        byte[] signed = Authenticator.hmac("HmacSHA256", List.of(NEW)).sign(assignment);

        assertThatThrownBy(() -> Authenticator.hmac("HmacSHA256", List.of(OLD)).verify(signed))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Authenticator.hmac("HmacSHA512", List.of(NEW)).verify(signed))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void untagged_bytes_are_refused_by_a_node_that_expects_a_tag() {
        assertThatThrownBy(() -> Authenticator.hmac("HmacSHA256", List.of(NEW)).verify(assignment))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Authenticator.hmac("HmacSHA256", List.of(NEW)).verify(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shorter than its tag");
    }

    @Test
    void a_rotation_window_accepts_both_secrets_and_signs_with_the_new_one() {
        Authenticator rotating = Authenticator.hmac("HmacSHA256", List.of(NEW, OLD));

        assertThat(rotating.verify(Authenticator.hmac("HmacSHA256", List.of(OLD)).sign(assignment))).isEqualTo(assignment);
        assertThat(rotating.verify(Authenticator.hmac("HmacSHA256", List.of(NEW)).sign(assignment))).isEqualTo(assignment);
        assertThat(Authenticator.hmac("HmacSHA256", List.of(NEW)).verify(rotating.sign(assignment)))
                .as("a node already moved to the new secret still accepts what a rotating node signs")
                .isEqualTo(assignment);
    }

    @Test
    void disabled_authentication_passes_bytes_through() {
        Authenticator none = Authenticator.disabled();

        assertThat(none.verify(none.sign(assignment))).isEqualTo(assignment);
    }

    @Test
    void empty_secrets_and_unknown_algorithms_are_refused() {
        assertThatThrownBy(() -> Authenticator.hmac("HmacSHA256", List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Authenticator.hmac("HmacSHA256", List.of(new byte[0]))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Authenticator.hmac("NoSuchMac", List.of(NEW)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("NoSuchMac");
    }

    @Test
    void the_caller_keeps_no_handle_on_the_secret() {
        byte[] secret = NEW.clone();
        Authenticator auth = Authenticator.hmac("HmacSHA256", List.of(secret));
        byte[] signed = auth.sign(assignment);

        java.util.Arrays.fill(secret, (byte) 0);

        assertThat(auth.verify(signed)).isEqualTo(assignment);
    }
}
