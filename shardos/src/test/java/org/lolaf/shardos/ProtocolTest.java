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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class ProtocolTest {

    @Test
    void requests_and_answers_read_back() {
        assertThat(Protocol.readRequest(Protocol.fetch(7))).isEqualTo(new Protocol.Request(Protocol.Kind.FETCH, 7, 0));
        assertThat(Protocol.readRequest(Protocol.hello(65_534, -1)))
                .isEqualTo(new Protocol.Request(Protocol.Kind.HELLO, 65_534, -1));
        Protocol.Answer session = Protocol.readAnswer(Protocol.session(11, 22));
        assertThat(session.kind()).isEqualTo(Protocol.Kind.SESSION);
        assertThat(session.nonce()).isEqualTo(11);
        assertThat(session.session()).isEqualTo(22);
        assertThat(Protocol.readAnswer(Protocol.assignment(new byte[] {1, 2, 3})).payload()).containsExactly(1, 2, 3);
        assertThat(Protocol.readAnswer(Protocol.bare(Protocol.Kind.NOT_LEADER)).kind()).isEqualTo(Protocol.Kind.NOT_LEADER);
    }

    @Test
    void malformed_messages_are_refused() {
        assertThatThrownBy(() -> Protocol.readRequest(new byte[0])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {2, 1, 0, 1})).hasMessageContaining("version 2");
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {1, 9, 0, 1})).hasMessageContaining("unknown");
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {1, 2, 0, 1})).hasMessageContaining("truncated");
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {1, 1, 0, 1, 0})).hasMessageContaining("unexpected");
        assertThatThrownBy(() -> Protocol.readRequest(Protocol.bare(Protocol.Kind.REFUSED)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Protocol.readAnswer(Protocol.fetch(1))).hasMessageContaining("not an answer");
    }
}
