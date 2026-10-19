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

/**
 * How a shard moves from one node to another.
 */
public enum Handover {

    /**
     * Each node applies a new assignment as soon as it fetches it, so for a moment the old owner and the new one may
     * both act on a shard. Safe only if whatever the work touches refuses an epoch lower than the highest it has seen
     * for that shard: the new owner records its epoch there before working, and the old owner's late work then fails.
     * Needs no reply from the old owner and leaves no gap.
     */
    FENCED
}
