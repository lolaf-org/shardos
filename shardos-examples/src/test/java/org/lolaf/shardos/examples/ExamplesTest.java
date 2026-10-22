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
package org.lolaf.shardos.examples;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

/**
 * Runs every example and checks it shows what its README entry says it shows.
 */
class ExamplesTest {

    @Test
    void the_quickstart_moves_a_leaving_nodes_shards_to_the_others() throws Exception {
        String output = run(() -> QuickstartExample.main(new String[0]));

        assertThat(output).contains("node 3 leaves", "order-1 is shard");
        assertThat(output.substring(output.indexOf("node 3 leaves"))).doesNotContain("owned by node 3");
    }

    @Test
    void the_fenced_example_refuses_the_old_owners_late_write() throws Exception {
        String output = run(() -> FencedWritesExample.main(new String[0]));

        assertThat(output).contains("writes v1: accepted", "writes v2: accepted", "late write", "order-7 is v2");
        assertThat(output).containsOnlyOnce("refused");
    }

    @Test
    void the_drain_example_never_has_two_nodes_on_one_shard() throws Exception {
        String output = run(() -> DrainExample.main(new String[0]));

        assertThat(output).contains("node 3 works on []", "shards worked on by two nodes at once: 0");
    }

    @Test
    void the_placement_example_moves_only_what_each_change_forces() throws Exception {
        String output = run(() -> PlacementExample.main(new String[0]));

        assertThat(output).contains("node 4 joins us-east with weight 2", "node 1 is drained with weight 0");
        assertThat(output).doesNotContain("12 of 12 shards moved");
    }

    private static String run(Example example) throws Exception {
        PrintStream original = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
        try {
            example.run();
        } finally {
            System.setOut(original);
        }
        String output = captured.toString(StandardCharsets.UTF_8);
        original.print(output);
        return output;
    }

    @FunctionalInterface
    private interface Example {
        void run() throws Exception;
    }
}
