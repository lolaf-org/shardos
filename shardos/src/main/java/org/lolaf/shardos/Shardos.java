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
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
    private final Sessions sessions = new Sessions(new SecureRandom());
    private final ExecutorService loop;

    private volatile boolean leading;
    private volatile byte[] servedAssignment;
    private volatile Assignment current;

    private Shardos(Builder builder) {
        this.coordinator = builder.coordinator;
        this.transport = builder.transport;
        this.shardCount = builder.shardCount;
        this.placement = builder.placement;
        this.authenticator = builder.authenticator;
        int self = coordinator.selfId();
        this.loop = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "shardos-" + self);
            thread.setDaemon(true);
            return thread;
        });
    }

    public static Builder builder() {
        return new Builder();
    }

    public void start() {
        transport.start(Node.self(coordinator.selfId()), this::answer);
        coordinator.listen(new Events());
    }

    @Override
    public void close() {
        loop.shutdownNow();
        transport.close();
    }

    /**
     * The assignment this node last computed or applied, empty before the first.
     */
    public Optional<Assignment> assignment() {
        return Optional.ofNullable(current);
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
        List<Member> members = coordinator.members().stream().map(node -> Member.of(node.id())).collect(Collectors.toList());
        Assignment computed = placement.place(Epoch.of(term, 0), shardCount, members, Optional.ofNullable(current));
        Optional<Epoch> epoch = coordinator.publish();
        if (epoch.isEmpty()) {
            // Leadership ended between being told and publishing; the next leader assigns.
            leading = false;
            return;
        }
        current = computed.withEpoch(epoch.get());
        servedAssignment = authenticator.sign(Protocol.assignment(AssignmentCodec.encode(current)));
        log.info("node {} leads term {} and published {}", coordinator.selfId(), term, current);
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
            loop.execute(() -> Shardos.this.onLeadership(leader, term));
        }

        @Override
        public void onPublished(Node leader, Epoch epoch) {
        }

        @Override
        public void onDeparted(int nodeId) {
        }

        @Override
        public void onUnreachable(int nodeId) {
        }

        @Override
        public void onReachable(int nodeId) {
        }
    }

    public static final class Builder {

        private Coordinator coordinator;
        private Transport transport;
        private ShardCount shardCount;
        private Placement placement = Placement.spread();
        private Authenticator authenticator;

        private Builder() {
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
