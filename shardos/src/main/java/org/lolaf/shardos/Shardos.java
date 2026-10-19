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

import java.security.SecureRandom;
import java.util.Random;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

/**
 * A node's view of the cluster's shards: built from a coordinator and a transport, started once, stopped once.
 *
 * <p>Every change of state happens on one thread of its own, fed by the coordinator's events, so nothing in it is
 * locked. Requests from other nodes are answered on the transport's threads from what that thread last published.
 */
@Slf4j
public final class Shardos implements AutoCloseable {

    private final Coordinator coordinator;
    private final Transport transport;
    private final ShardCount shardCount;
    private final Placement placement;
    private final Authenticator authenticator;
    private static final long FIRST_RETRY_MILLIS = 50;
    private static final long LAST_RETRY_MILLIS = 2_000;

    private final ShardsListener listener;
    private final Duration silenceGrace;
    private final Handover handover;
    private final long leaseMillis;
    private final Sessions sessions;
    private final Loop loop;
    private final int self;

    private volatile boolean leading;
    private volatile byte[] servedAssignment;
    private volatile Assignment current;
    private Epoch wanted;
    private int attempts;
    private long leadingTerm;
    private final Set<Integer> gone = new HashSet<>();
    private final Map<Integer, Long> silentSince = new HashMap<>();
    private long silences;

    private Shardos(Builder builder) {
        this.coordinator = builder.coordinator;
        this.transport = builder.transport;
        this.shardCount = builder.shardCount;
        this.placement = builder.placement;
        this.authenticator = builder.authenticator;
        this.listener = builder.listener;
        this.silenceGrace = builder.silenceGrace;
        this.handover = builder.handover;
        this.leaseMillis = builder.handover == Handover.ACKNOWLEDGED ? builder.leaseDuration.toMillis() : 0;
        this.self = coordinator.selfId();
        this.loop = builder.loop != null ? builder.loop : Loop.thread("shardos-" + self);
        this.sessions = new Sessions(builder.random != null ? builder.random : new SecureRandom());
    }

    public static Builder builder() {
        return new Builder();
    }

    public void start() {
        transport.start(Node.self(self), this::answer);
        coordinator.listen(new Events());
    }

    @Override
    public void close() {
        loop.shutdown();
        transport.close();
    }

    /**
     * The assignment this node last computed or applied, empty before the first.
     */
    public Optional<Assignment> assignment() {
        return Optional.ofNullable(current);
    }

    /**
     * The epoch of the assignment in force here: carry it with every action on a shard.
     */
    public Optional<Epoch> epoch() {
        return assignment().map(Assignment::epoch);
    }

    /**
     * Who owns a shard and the epoch that says so, read together. Before the first assignment, empty.
     */
    public Optional<Ownership> ownership(int shard) {
        Assignment assignment = current;
        if (assignment == null) {
            return Optional.empty();
        }
        int owner = assignment.owner(shard).orElse(-1);
        return Optional.of(new Ownership(shard, owner, owner == self, assignment.epoch()));
    }

    public Optional<Ownership> ownership(String key) {
        return ownership(shardCount.shardOf(key));
    }

    /**
     * Whether this node owns a shard right now. For anything with a side effect, read {@link #ownership(int)}
     * instead, which carries the epoch to fence it with.
     */
    public boolean owns(int shard) {
        Assignment assignment = current;
        return assignment != null && assignment.owner(shard).orElse(-1) == self;
    }

    public boolean owns(String key) {
        return owns(shardCount.shardOf(key));
    }

    /**
     * The node that owns a key's shard, empty before any assignment or while nobody owns it.
     */
    public OptionalInt owner(String key) {
        Assignment assignment = current;
        return assignment == null ? OptionalInt.empty() : assignment.owner(shardCount.shardOf(key));
    }

    public int[] ownedShards() {
        Assignment assignment = current;
        return assignment == null ? new int[0] : assignment.ownedBy(self);
    }

    private void onLeadership(Optional<Node> leader, long term) {
        boolean self = leader.map(Node::isSelf).orElse(false);
        if (self) {
            lead(term);
        } else if (leading) {
            leading = false;
            servedAssignment = null;
            sessions.clear();
        }
    }

    private void lead(long term) {
        leading = true;
        leadingTerm = term;
        assign("leads term " + term);
    }

    /**
     * Places the shards over the members still present and publishes the result. Only the leader assigns.
     */
    private void assign(String why) {
        if (!leading) {
            return;
        }
        List<Member> members = coordinator.members().stream()
                .filter(node -> !gone.contains(node.id()))
                .map(node -> Member.of(node.id()))
                .collect(Collectors.toList());
        Assignment computed = placement.place(Epoch.of(leadingTerm, 0), shardCount, members, Optional.ofNullable(current));
        Optional<Epoch> epoch = coordinator.publish();
        if (epoch.isEmpty()) {
            // Leadership ended between being told and publishing; the next leader assigns.
            leading = false;
            return;
        }
        wanted = null;
        Assignment published = computed.stamped(epoch.get(), handover, leaseMillis);
        servedAssignment = authenticator.sign(Protocol.assignment(AssignmentCodec.encode(published)));
        log.info("node {} {} and published {} over {} members", self, why, published, members.size());
        apply(published);
    }

    private void onDeparted(int node) {
        silentSince.remove(node);
        if (gone.add(node)) {
            assign("saw node " + node + " leave");
        }
    }

    /**
     * Silence moves nothing until it has lasted the grace period: a paused node looks exactly like a dead one, and
     * moving its shards on every pause would reshuffle them for nothing. A node that flaps restarts the wait.
     */
    private void onUnreachable(int node) {
        if (gone.contains(node)) {
            return;
        }
        long silence = ++silences;
        silentSince.put(node, silence);
        loop.schedule(() -> {
            if (Long.valueOf(silence).equals(silentSince.get(node))) {
                silentSince.remove(node);
                gone.add(node);
                assign("lost node " + node + " after " + silenceGrace.toMillis() + "ms of silence");
            }
        }, silenceGrace.toMillis());
    }

    private void onReachable(int node) {
        silentSince.remove(node);
        if (gone.remove(node)) {
            assign("saw node " + node + " come back");
        }
    }

    private void onPublished(Node leader, Epoch epoch) {
        if (leader.isSelf()) {
            return;
        }
        Assignment held = current;
        if ((held != null && !epoch.isAfter(held.epoch())) || (wanted != null && !epoch.isAfter(wanted))) {
            return;
        }
        wanted = epoch;
        attempts = 0;
        fetch(leader, epoch);
    }

    private void fetch(Node leader, Epoch target) {
        transport.request(leader, authenticator.sign(Protocol.fetch(self)))
                .whenComplete((answer, failure) -> onLoop(() -> fetched(leader, target, answer, failure)));
    }

    /**
     * Applies the answer if it is the assignment asked for, gives up when the node no longer leads, and otherwise
     * tries again: a follower can be told of a publication before the leader stores it.
     */
    private void fetched(Node leader, Epoch target, byte[] signed, Throwable failure) {
        if (!target.equals(wanted)) {
            return;
        }
        String problem;
        if (failure != null) {
            problem = failure.toString();
        } else {
            try {
                Protocol.Answer answer = Protocol.readAnswer(authenticator.verify(signed));
                if (answer.kind() == Protocol.Kind.NOT_LEADER) {
                    log.debug("node {} no longer leads; waiting for the next publication", leader.id());
                    wanted = null;
                    return;
                }
                if (answer.kind() == Protocol.Kind.ASSIGNMENT) {
                    Assignment fetched = AssignmentCodec.decode(answer.payload());
                    if (fetched.handover() != handover) {
                        log.error("node {} is configured for a {} handover but leader {} publishes {}: every node of"
                                        + " a cluster must use the same, so {} is not applied", self, handover,
                                leader.id(), fetched.handover(), fetched.epoch());
                        wanted = null;
                        return;
                    }
                    Epoch epoch = fetched.epoch();
                    if (epoch.term() == target.term() && epoch.version() >= target.version()) {
                        wanted = null;
                        apply(fetched);
                        return;
                    }
                    problem = "it served " + epoch + " where " + target + " was published";
                } else {
                    problem = "it answered " + answer.kind();
                }
            } catch (IllegalArgumentException refused) {
                problem = refused.getMessage();
            }
        }
        long delay = Math.min(LAST_RETRY_MILLIS, FIRST_RETRY_MILLIS << Math.min(attempts, 6));
        attempts++;
        log.debug("fetching {} from node {} failed ({}); retrying in {}ms", target, leader.id(), problem, delay);
        loop.schedule(() -> {
            if (target.equals(wanted)) {
                fetch(leader, target);
            }
        }, delay);
    }

    private void apply(Assignment next) {
        Assignment previous = current;
        current = next;
        int[] now = next.ownedBy(self);
        int[] before = previous == null ? new int[0] : previous.ownedBy(self);
        int[] acquired = Arrays.stream(now).filter(shard -> Arrays.binarySearch(before, shard) < 0).toArray();
        int[] released = Arrays.stream(before).filter(shard -> Arrays.binarySearch(now, shard) < 0).toArray();
        log.info("node {} applied {}: {} shards, {} acquired, {} released", self, next.epoch(), now.length,
                acquired.length, released.length);
        try {
            listener.onShardsChanged(acquired, released, next.epoch());
        } catch (RuntimeException failure) {
            log.error("a shards listener threw on {}; the assignment is applied regardless", next.epoch(), failure);
        }
    }

    private void onLoop(Runnable task) {
        loop.execute(task);
    }

    private byte[] answer(byte[] signed) {
        Protocol.Request request;
        try {
            request = Protocol.readRequest(authenticator.verify(signed));
        } catch (IllegalArgumentException refused) {
            log.debug("refused a request: {}", refused.getMessage());
            return authenticator.sign(Protocol.bare(Protocol.Kind.REFUSED));
        }
        if (!leading) {
            return authenticator.sign(Protocol.bare(Protocol.Kind.NOT_LEADER));
        }
        switch (request.kind()) {
            case FETCH: {
                byte[] served = servedAssignment;
                return served != null ? served : authenticator.sign(Protocol.bare(Protocol.Kind.NONE_YET));
            }
            case HELLO:
                return authenticator.sign(Protocol.session(request.nonce(), sessions.open(request.sender())));
            default:
                return authenticator.sign(Protocol.bare(Protocol.Kind.REFUSED));
        }
    }

    /**
     * Hands every event to the shardos thread, so the coordinator's own thread is never held.
     */
    private final class Events implements CoordinatorListener {

        @Override
        public void onLeadership(Optional<Node> leader, long term) {
            onLoop(() -> Shardos.this.onLeadership(leader, term));
        }

        @Override
        public void onPublished(Node leader, Epoch epoch) {
            onLoop(() -> Shardos.this.onPublished(leader, epoch));
        }

        @Override
        public void onDeparted(int nodeId) {
            onLoop(() -> Shardos.this.onDeparted(nodeId));
        }

        @Override
        public void onUnreachable(int nodeId) {
            onLoop(() -> Shardos.this.onUnreachable(nodeId));
        }

        @Override
        public void onReachable(int nodeId) {
            onLoop(() -> Shardos.this.onReachable(nodeId));
        }
    }

    public static final class Builder {

        private Coordinator coordinator;
        private Transport transport;
        private ShardCount shardCount;
        private Placement placement = Placement.spread();
        private Authenticator authenticator;
        private ShardsListener listener = (acquired, released, epoch) -> {
        };
        private Duration silenceGrace = Duration.ofSeconds(30);
        private Handover handover = Handover.FENCED;
        private Duration leaseDuration = Duration.ofSeconds(10);
        private Loop loop;
        private Random random;

        private Builder() {
        }

        /**
         * How shards move between nodes; {@link Handover#FENCED} by default. Every node of a cluster must use the same.
         */
        public Builder handover(Handover handover) {
            this.handover = Objects.requireNonNull(handover, "handover");
            return this;
        }

        /**
         * How long an owner's lease lasts in an {@link Handover#ACKNOWLEDGED} handover, 10s by default; renewed every
         * third of it. The leader's value is the one every node uses. Longer tolerates longer pauses without losing
         * shards, and makes a crashed owner's shards wait longer before moving.
         */
        public Builder leaseDuration(Duration leaseDuration) {
            if (leaseDuration.toMillis() < 1 || leaseDuration.toMillis() > 0xFFFF_FFFFL) {
                throw new IllegalArgumentException("leaseDuration must be 1ms to 2^32ms, but was " + leaseDuration);
            }
            this.leaseDuration = leaseDuration;
            return this;
        }

        /**
         * How long a member may stay unreachable before its shards move, 30s by default. Keep it well above the
         * election's own probe timeout and the longest pause expected: a member that announces its departure is
         * reassigned at once whatever this is.
         */
        public Builder silenceGrace(Duration silenceGrace) {
            if (silenceGrace.isNegative() || silenceGrace.isZero()) {
                throw new IllegalArgumentException("silenceGrace must be positive, but was " + silenceGrace);
            }
            this.silenceGrace = silenceGrace;
            return this;
        }

        /**
         * Told of every change to this node's shards. One listener, fixed at build time.
         */
        public Builder listener(ShardsListener listener) {
            this.listener = Objects.requireNonNull(listener, "listener");
            return this;
        }

        public Builder coordinator(Coordinator coordinator) {
            this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
            return this;
        }

        public Builder transport(Transport transport) {
            this.transport = Objects.requireNonNull(transport, "transport");
            return this;
        }

        public Builder shardCount(ShardCount shardCount) {
            this.shardCount = Objects.requireNonNull(shardCount, "shardCount");
            return this;
        }

        public Builder placement(Placement placement) {
            this.placement = Objects.requireNonNull(placement, "placement");
            return this;
        }

        /**
         * The secret every node shares, HMAC-SHA256. Required unless {@link #unauthenticated()} is chosen instead.
         */
        public Builder secret(byte[] secret) {
            this.authenticator = Authenticator.hmacSha256(secret);
            return this;
        }

        /**
         * Several secrets during a rotation: the first signs, any verifies.
         */
        public Builder secrets(String algorithm, List<byte[]> secrets) {
            this.authenticator = Authenticator.hmac(algorithm, secrets);
            return this;
        }

        /**
         * No authentication, for a network every host on which is trusted: anyone who can reach the port can then
         * decide which shards a node owns.
         */
        public Builder unauthenticated() {
            this.authenticator = Authenticator.disabled();
            return this;
        }

        /**
         * The simulation's clock instead of a thread of its own.
         */
        Builder loop(Loop loop) {
            this.loop = loop;
            return this;
        }

        /**
         * A seeded source for session ids, so a simulated run repeats exactly.
         */
        Builder random(Random random) {
            this.random = random;
            return this;
        }

        public Shardos build() {
            Objects.requireNonNull(coordinator, "coordinator");
            Objects.requireNonNull(transport, "transport");
            Objects.requireNonNull(shardCount, "shardCount");
            if (authenticator == null) {
                throw new IllegalStateException("choose secret(...) or unauthenticated(): without a secret, anyone who"
                        + " can reach a node can decide which shards it owns, so it is never the silent default");
            }
            return new Shardos(this);
        }
    }
}
