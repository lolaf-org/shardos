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
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MembershipTest {

    private static final Duration GRACE = Duration.ofMillis(300);

    private final ScriptedCoordinator coordinator = new ScriptedCoordinator(1, 2, 3);
    private final Shardos leader = Shardos.builder()
            .coordinator(coordinator)
            .transport(new InMemoryTransport(InMemoryTransport.network()))
            .shardCount(ShardCount.of(12))
            .silenceGrace(GRACE)
            .unauthenticated()
            .build();

    @AfterEach
    void close() {
        leader.close();
    }

    @Test
    void a_departed_node_loses_its_shards_at_once() {
        leading();

        coordinator.departed(3);

        await().atMost(1, TimeUnit.SECONDS).until(() -> coordinator.publications() == 2);
        assertThat(owned(3)).isZero();
        assertThat(owned(1) + owned(2)).isEqualTo(12);
    }

    @Test
    void silence_moves_nothing_until_the_grace_period_is_over() throws InterruptedException {
        leading();

        coordinator.unreachable(3);
        Thread.sleep(GRACE.toMillis() / 2);

        assertThat(coordinator.publications()).as("half the grace period: maybe only a pause").isEqualTo(1);
        assertThat(owned(3)).isEqualTo(4);

        await().atMost(2, TimeUnit.SECONDS).until(() -> coordinator.publications() == 2);
        assertThat(owned(3)).as("silent for the whole grace period: gone").isZero();
    }

    @Test
    void a_node_back_before_the_grace_period_keeps_its_shards() throws InterruptedException {
        leading();

        coordinator.unreachable(3);
        Thread.sleep(GRACE.toMillis() / 3);
        coordinator.reachable(3);
        Thread.sleep(GRACE.toMillis() * 2);

        assertThat(coordinator.publications()).as("a pause, not a departure").isEqualTo(1);
        assertThat(owned(3)).isEqualTo(4);
    }

    @Test
    void a_flapping_node_restarts_its_grace_period() throws InterruptedException {
        leading();

        coordinator.unreachable(3);
        Thread.sleep(GRACE.toMillis() * 2 / 3);
        coordinator.reachable(3);
        coordinator.unreachable(3);
        Thread.sleep(GRACE.toMillis() * 2 / 3);

        assertThat(coordinator.publications())
                .as("silent for more than the grace period in all, but never for the whole of it at once")
                .isEqualTo(1);
        await().atMost(2, TimeUnit.SECONDS).until(() -> coordinator.publications() == 2);
    }

    @Test
    void a_node_that_comes_back_gets_its_share_again() {
        leading();
        coordinator.departed(3);
        await().atMost(1, TimeUnit.SECONDS).until(() -> owned(3) == 0);

        coordinator.reachable(3);

        await().atMost(1, TimeUnit.SECONDS).until(() -> owned(3) == 4);
        assertThat(coordinator.publications()).isEqualTo(3);
    }

    @Test
    void a_follower_tracks_departures_but_assigns_nothing() throws InterruptedException {
        leader.start();
        coordinator.follow(2, 4);

        coordinator.departed(3);
        Thread.sleep(200);

        assertThat(coordinator.publications()).isZero();
        assertThat(leader.assignment()).isEmpty();
    }

    @Test
    void a_new_leader_leaves_out_a_node_it_saw_leave_before_it_led() {
        leader.start();
        coordinator.follow(2, 4);
        coordinator.departed(3);

        coordinator.lead(5);

        await().atMost(1, TimeUnit.SECONDS).until(() -> leader.assignment().isPresent());
        assertThat(owned(3)).isZero();
        assertThat(owned(1) + owned(2)).isEqualTo(12);
    }

    private void leading() {
        leader.start();
        coordinator.lead(4);
        await().atMost(1, TimeUnit.SECONDS).until(() -> leader.assignment().isPresent());
        assertThat(owned(3)).isEqualTo(4);
    }

    private int owned(int node) {
        return leader.assignment().map(assignment -> assignment.ownedBy(node).length).orElse(0);
    }
}
