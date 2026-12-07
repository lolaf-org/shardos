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

import java.util.Optional;
import java.util.Random;
import java.util.function.Consumer;

import lombok.extern.slf4j.Slf4j;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.api.Transport;

/**
 * A follower's side of a node: fetching what the leader publishes, and talking to the leader one request at a time,
 * within a session the leader opened. The shardos thread only.
 */
@Slf4j
final class FollowerRole {

    private static final long FIRST_RETRY_MILLIS = 50;
    private static final long LAST_RETRY_MILLIS = 2_000;
    private static final int MAX_RETRY_DOUBLINGS = 6;
    private static final long NO_SESSION = 0;
    private static final long FIRST_VERSION = 1;

    private final DefaultShardos shardos;
    private final Transport transport;
    private final Authenticator authenticator;
    private final Handover handover;
    private final LeaseTerms leaseTerms;
    private final Loop loop;
    private final Random nonces;
    private final LeaderRole leaderRole;
    private final OwnLease ownLease;
    private final Releases releases;
    private final int selfId;

    private Node leader;
    private long term;
    private long session;
    private long sequence;
    private boolean inFlight;
    private boolean renewDue;
    private boolean announceDue;
    private boolean releaseDeferred;

    private Epoch fetchingEpoch;
    private int fetchAttempts;

    FollowerRole(DefaultShardos shardos, ShardosSettings settings, LeaseTerms leaseTerms, Authenticator authenticator,
                 Loop loop, Random nonces, LeaderRole leaderRole, OwnLease ownLease, Releases releases) {
        this.shardos = shardos;
        this.transport = settings.transport();
        this.authenticator = authenticator;
        this.handover = settings.handover();
        this.leaseTerms = leaseTerms;
        this.loop = loop;
        this.nonces = nonces;
        this.leaderRole = leaderRole;
        this.ownLease = ownLease;
        this.releases = releases;
        this.selfId = settings.coordinator().selfId();
    }

    /**
     * Null when this node leads, or nobody does.
     */
    Node leader() {
        return leader;
    }

    /**
     * @param leader null when this node leads, or nobody does
     */
    void follow(Node leader, long term) {
        this.leader = leader;
        this.term = term;
        session = NO_SESSION;
        inFlight = false;
    }

    void renewSoon() {
        renewDue = true;
    }

    void announceSoon() {
        announceDue = true;
        renewDue = true;
    }

    /**
     * Every tick renews, and gives a release the leader called stale another try.
     */
    void tick() {
        renewDue = true;
        releaseDeferred = false;
    }

    void published(Node from, Epoch epoch) {
        fetchAtLeast(from, epoch);
    }

    void stopFetching() {
        fetchingEpoch = null;
    }

    private void fetchAtLeast(Node from, Epoch epoch) {
        if (from.isSelf()) {
            return;
        }
        Assignment current = shardos.current();
        if ((current != null && !epoch.isAfter(current.epoch()))
                || (fetchingEpoch != null && !epoch.isAfter(fetchingEpoch))) {
            return;
        }
        fetchingEpoch = epoch;
        fetchAttempts = 0;
        fetch(from, epoch);
    }

    private void fetch(Node from, Epoch target) {
        transport.request(from, authenticator.sign(Protocol.fetch(selfId)))
                .whenComplete((answer, failure) -> loop.execute(() -> fetched(from, target, answer, failure)));
    }

    /**
     * Applies the answer if it is the assignment asked for, gives up when the node no longer leads, and otherwise
     * tries again: a follower can be told of a publication before the leader stores it.
     */
    private void fetched(Node from, Epoch target, byte[] signed, Throwable failure) {
        if (!target.equals(fetchingEpoch)) {
            return;
        }
        Optional<String> problem = failure != null ? Optional.of(failure.toString()) : settle(from, target, signed);
        problem.ifPresent(why -> retryFetch(from, target, why));
    }

    /**
     * @return why the fetch must be tried again, or empty once it is settled: applied, or given up
     */
    private Optional<String> settle(Node from, Epoch target, byte[] signed) {
        try {
            Protocol.Answer answer = Protocol.readAnswer(authenticator.verify(signed));
            switch (answer.kind()) {
                case NOT_LEADER:
                    log.debug("node {} no longer leads; waiting for the next publication", from.id());
                    fetchingEpoch = null;
                    return Optional.empty();
                case ASSIGNMENT:
                    return settle(from, target, AssignmentCodec.decode(answer.payload()));
                default:
                    return Optional.of("it answered " + answer.kind());
            }
        } catch (IllegalArgumentException refused) {
            return Optional.of(refused.getMessage());
        }
    }

    private Optional<String> settle(Node from, Epoch target, Assignment fetched) {
        if (fetched.handover() != handover) {
            log.error("node {} is configured for a {} handover but leader {} publishes {}: every node of"
                            + " a cluster must use the same, so {} is not applied", selfId, handover,
                    from.id(), fetched.handover(), fetched.epoch());
            fetchingEpoch = null;
            return Optional.empty();
        }
        Epoch epoch = fetched.epoch();
        if (epoch.term() != target.term() || epoch.version() < target.version()) {
            return Optional.of("it served " + epoch + " where " + target + " was published");
        }
        fetchingEpoch = null;
        shardos.apply(fetched);
        return Optional.empty();
    }

    private void retryFetch(Node from, Epoch target, String problem) {
        long delay = Math.min(LAST_RETRY_MILLIS, FIRST_RETRY_MILLIS << Math.min(fetchAttempts, MAX_RETRY_DOUBLINGS));
        fetchAttempts++;
        log.debug("fetching {} from node {} failed ({}); retrying in {}ms", target, from.id(), problem, delay);
        loop.schedule(() -> {
            if (target.equals(fetchingEpoch)) {
                fetch(from, target);
            }
        }, delay);
    }

    /**
     * Sends the next request, if none is in flight: a HELLO without a session; then, acknowledged, any release waiting,
     * otherwise a renewal; fenced, an announcement once per session and per declaration. Called on every tick and
     * whenever there may be something to send.
     */
    void pump() {
        if (leaderRole.isLeading() || leader == null || inFlight) {
            return;
        }
        nextRequest().ifPresent(request -> {
            inFlight = true;
            request.run();
        });
    }

    private Optional<Runnable> nextRequest() {
        if (session == NO_SESSION) {
            return Optional.of(this::hello);
        }
        if (!leaseTerms.leased()) {
            return announceDue ? Optional.of(this::announce) : Optional.empty();
        }
        if (releases.hasUnsent() && !releaseDeferred) {
            return Optional.of(this::release);
        }
        return renewDue ? Optional.of(this::renew) : Optional.empty();
    }

    private void hello() {
        long nonce = nonces.nextLong();
        send(Protocol.hello(selfId, nonce), answer -> {
            if (answer.kind() == Protocol.AnswerKind.SESSION && answer.nonce() == nonce) {
                session = answer.session();
                sequence = 0;
                renewDue = true;
                announceDue = true;
            }
        });
    }

    private void announce() {
        Member announced = shardos.declared();
        sendInSession((sentSession, sentSequence) -> Protocol.announce(selfId, sentSession, sentSequence, announced),
                answer -> {
                    if (answer.kind() == Protocol.AnswerKind.ANNOUNCED && announced.equals(shardos.declared())) {
                        announceDue = false;
                    }
                });
    }

    private void release() {
        int[] shards = releases.unsent();
        Epoch under = shardos.current().epoch();
        sendInSession((sentSession, sentSequence) -> Protocol.release(selfId, sentSession, sentSequence, under, shards),
                answer -> {
                    if (answer.kind() == Protocol.AnswerKind.RELEASED) {
                        releases.delivered(shards);
                    } else if (answer.kind() == Protocol.AnswerKind.STALE) {
                        releaseDeferred = true;
                    }
                });
    }

    private void renew() {
        renewDue = false;
        Assignment current = shardos.current();
        Epoch heldEpoch = current == null ? null : current.epoch();
        int[] claimed = current == null ? Shards.NONE : current.ownedBy(selfId);
        long sentAt = loop.nowNanos();
        long leaseNanos = leaseTerms.nanosUnder(current);
        Node to = leader;
        long sentInTerm = term;
        sendInSession(
                (sentSession, sentSequence) -> Protocol.renew(selfId, sentSession, sentSequence, heldEpoch, shardos.declared()),
                answer -> {
                    long expiresAt = sentAt + leaseNanos - answer.confirmedAgoNanos();
                    switch (answer.kind()) {
                        case RENEWED:
                            ownLease.extend(expiresAt, claimed);
                            break;
                        case PENDING:
                            ownLease.continueIfUnbrokenAt(sentAt, expiresAt);
                            break;
                        case STALE:
                            // Whatever this leader published in its term is newer than what this node holds.
                            fetchAtLeast(to, Epoch.of(sentInTerm, FIRST_VERSION));
                            break;
                        default:
                            break;
                    }
                });
    }

    @FunctionalInterface
    private interface SessionRequest {
        byte[] bytes(long session, long sequence);
    }

    /**
     * Sends a request of the current session, and hands on the answer that echoes it. Any other answer ends the
     * session if it is a refusal.
     */
    private void sendInSession(SessionRequest request, Consumer<Protocol.Answer> onEcho) {
        long sentSession = session;
        long sentSequence = ++sequence;
        send(request.bytes(sentSession, sentSequence), answer -> {
            if (answer.session() == sentSession && answer.sequence() == sentSequence) {
                onEcho.accept(answer);
            } else if (answer.kind() == Protocol.AnswerKind.REFUSED || answer.kind() == Protocol.AnswerKind.NOT_LEADER) {
                session = NO_SESSION;
            }
        });
    }

    private void send(byte[] request, Consumer<Protocol.Answer> onAnswer) {
        Node to = leader;
        transport.request(to, authenticator.sign(request)).whenComplete((signed, failure) -> loop.execute(() -> {
            inFlight = false;
            if (failure == null && to.equals(leader)) {
                try {
                    onAnswer.accept(Protocol.readAnswer(authenticator.verify(signed)));
                } catch (IllegalArgumentException bad) {
                    log.debug("a bad answer from node {}: {}", to.id(), bad.getMessage());
                }
            }
            shardos.refresh();
            if (failure == null) {
                pump();
            }
        }));
    }
}
