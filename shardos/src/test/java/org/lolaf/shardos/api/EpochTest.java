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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class EpochTest {

    @Test
    void the_term_decides_before_the_version() {
        assertThat(Epoch.of(3, 1).isAfter(Epoch.of(2, 99)))
                .as("a new leader's first version beats everything its predecessor published")
                .isTrue();
        assertThat(Epoch.of(2, 5).isAfter(Epoch.of(2, 4))).isTrue();
        assertThat(Epoch.of(2, 4).isAfter(Epoch.of(2, 4))).isFalse();
        assertThat(Epoch.of(2, 4)).isEqualByComparingTo(Epoch.of(2, 4));
    }

    @Test
    void a_negative_term_or_version_is_refused() {
        assertThatThrownBy(() -> Epoch.of(-1, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Epoch.of(0, -1)).isInstanceOf(IllegalArgumentException.class);
    }
}
