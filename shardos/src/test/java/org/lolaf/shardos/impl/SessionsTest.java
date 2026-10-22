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

import java.security.SecureRandom;

import org.junit.jupiter.api.Test;

class SessionsTest {

    private final Sessions sessions = new Sessions(new SecureRandom());

    @Test
    void only_a_rising_sequence_on_the_current_session_is_accepted() {
        long session = sessions.open(2);

        assertThat(sessions.accept(2, session, 1)).isTrue();
        assertThat(sessions.accept(2, session, 1)).as("a replay of the same request").isFalse();
        assertThat(sessions.accept(2, session, 3)).isTrue();
        assertThat(sessions.accept(2, session, 2)).as("an older request arriving late").isFalse();
    }

    @Test
    void a_new_hello_retires_the_old_session() {
        long old = sessions.open(2);
        long current = sessions.open(2);

        assertThat(sessions.accept(2, old, 1)).isFalse();
        assertThat(sessions.accept(2, current, 1)).isTrue();
    }

    @Test
    void a_session_belongs_to_one_node_and_dies_with_the_leadership() {
        long session = sessions.open(2);

        assertThat(sessions.accept(3, session, 1)).as("another node presenting it").isFalse();
        sessions.clear();
        assertThat(sessions.accept(2, session, 1)).as("after the leader stepped down").isFalse();
    }
}
