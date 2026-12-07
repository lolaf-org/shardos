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
package org.lolaf.shardos.primos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.file.Path;
import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.ShardosSettings;

/**
 * A configured member that is never seen up must not keep its shards: primos reports it down once it misses its
 * first probes, or once it says it is leaving, and its shards move like any silent member's.
 */
class AbsentMemberTest {

    private static final int SHARDS = 12;
    private static final Duration GRACE = Duration.ofSeconds(3);

    @TempDir
    Path stores;
    private LoopbackCluster cluster;

    @BeforeEach
    void configure() {
        cluster = new LoopbackCluster("absent", 3, stores);
    }

    @AfterEach
    void stop() {
        cluster.nodes().forEach(LoopbackCluster.ClusterNode::stopCleanly);
    }

    @Test
    void a_member_that_never_starts_has_its_shards_moved_after_the_grace() {
        start(1);
        start(2);

        await().atMost(GRACE.multipliedBy(10)).until(() -> owned(1) + owned(2) == SHARDS);
    }

    @Test
    void a_member_that_leaves_before_it_is_seen_has_its_shards_moved_at_once() {
        start(1);
        start(2);
        start(3);
        cluster.node(3).stopCleanly();

        await().atMost(GRACE).until(() -> owned(1) + owned(2) == SHARDS);
        assertThat(cluster.node(1).shardos().assignment().orElseThrow().members()).hasSize(2);
    }

    private int owned(int id) {
        return cluster.node(id).shardos().ownedShards().length;
    }

    private void start(int id) {
        cluster.start(id, ShardosSettings.builder().shardCount(ShardCount.of(SHARDS)).silenceGrace(GRACE));
    }
}
