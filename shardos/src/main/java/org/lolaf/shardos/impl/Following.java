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
final class Following {

    private static final long FIRST_RETRY_MILLIS = 50;
    private static final long LAST_RETRY_MILLIS = 2_000;

    private final DefaultShardos node;
    private final Transport transport;
    private final Authenticator authenticator;
    private final Handover handover;
    private final long leaseMillis;
    private final Loop loop;
    private final Random random;
    private final Leading leading;
    private final OwnLease lease;
    private final Releases releases;
    private final int self;

    private Node leader;
    private long term;
    private long session;
    private long sequence;
    private boolean inFlight;
    private boolean renewDue;
    private boolean announceDue;
    private boolean releaseDeferred;

    private Epoch wanted;
    private int attempts;

    Following(DefaultShardos node, ShardosSettings settings, Authenticator authenticator, Loop loop, Random random,
              Leading leading, OwnLease lease, Releases releases) {
        this.node = node;
        this.transport = settings.transport();
        this.authenticator = authenticator;
        this.handover = settings.handover();
        this.leaseMillis = DefaultShardos.leaseMillis(settings);
        this.loop = loop;
        this.random = random;
        this.leading = leading;
        this.lease = lease;
        this.releases = releases;
        this.self = settings.coordinator().selfId();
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
        session = 0;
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
        if (from.isSelf()) {
            return;
        }
        Assignment held = node.current();
        if ((held != null && !epoch.isAfter(held.epoch())) || (wanted != null && !epoch.isAfter(wanted))) {
            return;
        }
        wanted = epoch;
        attempts = 0;
        fetch(from, epoch);
    }

    void stopFetching() {
        wanted = null;
    }

    private void fetch(Node from, Epoch target) {
        transport.request(from, authenticator.sign(Protocol.fetch(self)))
                .whenComplete((answer, failure) -> loop.execute(() -> fetched(from, target, answer, failure)));
    }

    /**
     * Applies the answer if it is the assignment asked for, gives up when the node no longer leads, and otherwise
     * tries again: a follower can be told of a publication before the leader stores it.
     */
    private void fetched(Node from, Epoch target, byte[] signed, Throwable failure) {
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
                    log.debug("node {} no longer leads; waiting for the next publication", from.id());
                    wanted = null;
                    return;
                }
                if (answer.kind() == Protocol.Kind.ASSIGNMENT) {
                    Assignment fetched = AssignmentCodec.decode(answer.payload());
                    if (fetched.handover() != handover) {
                        log.error("node {} is configured for a {} handover but leader {} publishes {}: every node of"
                                        + " a cluster must use the same, so {} is not applied", self, handover,
                                from.id(), fetched.handover(), fetched.epoch());
                        wanted = null;
                        return;
                    }
                    Epoch epoch = fetched.epoch();
                    if (epoch.term() == target.term() && epoch.version() >= target.version()) {
                        wanted = null;
                        node.apply(fetched);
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
        log.debug("fetching {} from node {} failed ({}); retrying in {}ms", target, from.id(), problem, delay);
        loop.schedule(() -> {
            if (target.equals(wanted)) {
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
        if (leading.isLeading() || leader == null || inFlight) {
            return;
        }
        boolean acknowledged = handover == Handover.ACKNOWLEDGED;
        boolean releasing = acknowledged && releases.hasUnsent() && !releaseDeferred;
        boolean announcing = !acknowledged && announceDue;
        if (session != 0 && !releasing && !announcing && !(acknowledged && renewDue)) {
            return;
        }
        inFlight = true;
        if (session == 0) {
            hello();
        } else if (announcing) {
            announce();
        } else if (releasing) {
            release();
        } else {
            renew();
        }
    }

    private void hello() {
        long nonce = random.nextLong();
        send(Protocol.hello(self, nonce), answer -> {
            if (answer.kind() == Protocol.Kind.SESSION && answer.nonce() == nonce) {
                session = answer.session();
                sequence = 0;
                renewDue = true;
                announceDue = true;
            }
        });
    }

    private void announce() {
        long sentSession = session;
        long sentSequence = ++sequence;
        Member announced = node.declared();
        send(Protocol.announce(self, sentSession, sentSequence, announced), answer -> {
            if (answer.kind() == Protocol.Kind.ANNOUNCED && echoes(answer, sentSession, sentSequence)
                    && announced.equals(node.declared())) {
                announceDue = false;
            } else {
                resetIfRefused(answer);
            }
        });
    }

    private void release() {
        long sentSession = session;
        long sentSequence = ++sequence;
        int[] shards = releases.unsent();
        Epoch under = node.current().epoch();
        send(Protocol.release(self, sentSession, sentSequence, under, shards), answer -> {
            if (answer.kind() == Protocol.Kind.RELEASED && echoes(answer, sentSession, sentSequence)) {
                releases.delivered(shards);
            } else if (answer.kind() == Protocol.Kind.STALE && echoes(answer, sentSession, sentSequence)) {
                releaseDeferred = true;
            } else {
                resetIfRefused(answer);
            }
        });
    }

    private void renew() {
        long sentSession = session;
        long sentSequence = ++sequence;
        renewDue = false;
        Assignment held = node.current();
        Epoch heldEpoch = held == null ? null : held.epoch();
        int[] claimed = held == null ? new int[0] : held.ownedBy(self);
        long sentAt = loop.nowNanos();
        long leaseNanos = (held == null ? leaseMillis : held.leaseMillis()) * 1_000_000;
        Node to = leader;
        long sentInTerm = term;
        send(Protocol.renew(self, sentSession, sentSequence, heldEpoch, node.declared()), answer -> {
            if (answer.kind() == Protocol.Kind.RENEWED && echoes(answer, sentSession, sentSequence)) {
                lease.extend(sentAt + leaseNanos - answer.confirmedAgoNanos(), claimed);
            } else if (answer.kind() == Protocol.Kind.PENDING && echoes(answer, sentSession, sentSequence)) {
                lease.continueIfUnbrokenAt(sentAt, sentAt + leaseNanos - answer.confirmedAgoNanos());
            } else if (answer.kind() == Protocol.Kind.STALE && echoes(answer, sentSession, sentSequence)) {
                published(to, Epoch.of(sentInTerm, 1));
            } else {
                resetIfRefused(answer);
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
            node.refresh();
            if (failure == null) {
                pump();
            }
        }));
    }

    private static boolean echoes(Protocol.Answer answer, long session, long sequence) {
        return answer.session() == session && answer.sequence() == sequence;
    }

    private void resetIfRefused(Protocol.Answer answer) {
        if (answer.kind() == Protocol.Kind.REFUSED || answer.kind() == Protocol.Kind.NOT_LEADER) {
            session = 0;
        }
    }
}
