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
package org.lolaf.shardos.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class Murmur3Test {

    // Computed with Guava's murmur3_32_fixed, an independent implementation, and matching the vectors MurmurHash3's
    // author publishes. The inputs end on every tail length, 0 to 3 bytes past a block, and one is multi-byte UTF-8.
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "0|''|00000000",
            "0|a|3c2569b2",
            "0|ab|9bbfd75f",
            "0|abc|b3dd93fa",
            "0|abcd|43ed676a",
            "0|abcde|e89b9af6",
            "0|Hello, world!|c0363e43",
            "0|The quick brown fox jumps over the lazy dog|2e4ff723",
            "0|été|3393660f",
            "1|''|514e28b7",
            "1|abc|aa75e9ff",
            "-1756908916|Hello, world!|24884cba",
            "-1756908916|The quick brown fox jumps over the lazy dog|2fa826cd",
    })
    void matches_the_reference_implementation(int seed, String input, String expectedHex) {
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);

        assertThat(Murmur3.hash32(bytes, 0, bytes.length, seed)).isEqualTo(Integer.parseUnsignedInt(expectedHex, 16));
    }

    @ParameterizedTest
    @CsvSource({"abcde", "The quick brown fox jumps over the lazy dog"})
    void hashes_only_the_slice_it_is_given(String input) {
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
        byte[] padded = new byte[bytes.length + 6];
        System.arraycopy(bytes, 0, padded, 3, bytes.length);

        assertThat(Murmur3.hash32(padded, 3, bytes.length, 0)).isEqualTo(Murmur3.hash32(bytes, 0, bytes.length, 0));
    }
}
