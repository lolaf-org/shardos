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

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;

class ProtocolTest {

    @Test
    void every_kind_has_the_code_docs_protocol_md_gives_it() {
        assertThat(Arrays.stream(Protocol.RequestKind.values()).map(kind -> kind.code() + " " + kind)).containsExactly(
                "1 FETCH", "2 HELLO", "8 HELD", "9 RENEW", "12 RELEASE", "15 ANNOUNCE");
        assertThat(Arrays.stream(Protocol.AnswerKind.values()).map(kind -> kind.code() + " " + kind)).containsExactly(
                "3 ASSIGNMENT", "4 NONE_YET", "5 NOT_LEADER", "6 SESSION", "7 REFUSED", "10 RENEWED", "11 STALE",
                "13 RELEASED", "14 PENDING", "16 ANNOUNCED");
        assertThat(Protocol.VERSION).isEqualTo((byte) 1);
    }

    @Test
    void requests_read_back() {
        Protocol.Request fetch = Protocol.readRequest(Protocol.fetch(7));
        assertThat(fetch.kind()).isEqualTo(Protocol.RequestKind.FETCH);
        assertThat(fetch.sender()).isEqualTo(7);
        assertThat(Protocol.readRequest(Protocol.held(8)).kind()).isEqualTo(Protocol.RequestKind.HELD);

        Protocol.Request hello = Protocol.readRequest(Protocol.hello(65_534, -1));
        assertThat(hello.sender()).isEqualTo(65_534);
        assertThat(hello.nonce()).isEqualTo(-1);

        Protocol.Request renew = Protocol.readRequest(Protocol.renew(3, 11, 12, Epoch.of(5, 6), Member.of(3, 7, "eu-west")));
        assertThat(renew.kind()).isEqualTo(Protocol.RequestKind.RENEW);
        assertThat(renew.session()).isEqualTo(11);
        assertThat(renew.sequence()).isEqualTo(12);
        assertThat(renew.epoch()).isEqualTo(Epoch.of(5, 6));
        assertThat(renew.declared()).isEqualTo(Member.of(3, 7, "eu-west"));

        Protocol.Request announce = Protocol.readRequest(Protocol.announce(3, 11, 14, Member.of(3, 65_535, "zone-é")));
        assertThat(announce.kind()).isEqualTo(Protocol.RequestKind.ANNOUNCE);
        assertThat(announce.session()).isEqualTo(11);
        assertThat(announce.sequence()).isEqualTo(14);
        assertThat(announce.declared()).as("the sender's own, in UTF-8").isEqualTo(Member.of(3, 65_535, "zone-é"));
        assertThat(Protocol.readRequest(Protocol.renew(3, 11, 13, null, Member.of(3))).epoch()).as("nothing held yet").isNull();

        Protocol.Request release = Protocol.readRequest(Protocol.release(4, 21, 22, Epoch.of(5, 7), new int[] {0, 65_535}));
        assertThat(release.epoch()).isEqualTo(Epoch.of(5, 7));
        assertThat(release.shards()).containsExactly(0, 65_535);
    }

    @Test
    void answers_read_back_with_what_identifies_their_request() {
        Protocol.Answer session = Protocol.readAnswer(Protocol.session(11, 22));
        assertThat(session.kind()).isEqualTo(Protocol.AnswerKind.SESSION);
        assertThat(session.nonce()).isEqualTo(11);
        assertThat(session.session()).isEqualTo(22);
        for (Protocol.AnswerKind kind : List.of(Protocol.AnswerKind.RENEWED, Protocol.AnswerKind.PENDING)) {
            Protocol.Answer lease = Protocol.readAnswer(Protocol.lease(kind, 31, 32, 33));
            assertThat(lease.kind()).isEqualTo(kind);
            assertThat(lease.session()).isEqualTo(31);
            assertThat(lease.sequence()).isEqualTo(32);
            assertThat(lease.confirmedAgoNanos()).isEqualTo(33);
        }
        for (Protocol.AnswerKind kind : List.of(Protocol.AnswerKind.STALE, Protocol.AnswerKind.RELEASED,
                Protocol.AnswerKind.ANNOUNCED)) {
            Protocol.Answer echo = Protocol.readAnswer(Protocol.echo(kind, 31, 32));
            assertThat(echo.kind()).isEqualTo(kind);
            assertThat(echo.session()).isEqualTo(31);
            assertThat(echo.sequence()).isEqualTo(32);
        }
        assertThat(Protocol.readAnswer(Protocol.assignment(new byte[] {1, 2, 3})).payload()).containsExactly(1, 2, 3);
        assertThat(Protocol.readAnswer(Protocol.bare(Protocol.AnswerKind.NOT_LEADER)).kind()).isEqualTo(Protocol.AnswerKind.NOT_LEADER);
    }

    @Test
    void malformed_messages_are_refused() {
        assertThatThrownBy(() -> Protocol.readRequest(new byte[0])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {2, 1, 0, 1})).hasMessageContaining("version 2");
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {1, 99, 0, 1})).hasMessageContaining("unknown");
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {1, 2, 0, 1})).hasMessageContaining("truncated");
        assertThatThrownBy(() -> Protocol.readRequest(new byte[] {1, 1, 0, 1, 0})).hasMessageContaining("unexpected");
        assertThatThrownBy(() -> Protocol.readRequest(Protocol.bare(Protocol.AnswerKind.REFUSED)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Protocol.readAnswer(Protocol.fetch(1))).hasMessageContaining("unknown answer kind");
        byte[] release = Protocol.release(4, 21, 22, Epoch.of(5, 7), new int[] {1});
        release[37] = (byte) 0x7F;
        assertThatThrownBy(() -> Protocol.readRequest(release)).hasMessageContaining("claims");
    }
}
