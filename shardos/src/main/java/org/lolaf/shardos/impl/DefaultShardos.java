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

import java.security.SecureRandom;
import java.time.Duration;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import lombok.extern.slf4j.Slf4j;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Coordinator;
import org.lolaf.shardos.api.CoordinatorListener;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.Ownership;
import org.lolaf.shardos.api.ReleaseConfirmation;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.Shardos;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.api.ShardsListener;
import org.lolaf.shardos.api.Transport;

/**
 * Holds the assignment in force and tells the listener what it means for this node; {@link LeaderRole} and
 * {@link FollowerRole} do the talking.
 *
 * <p>Every change of state happens on one thread of its own, fed by the coordinator's events, so the logic takes no
 * locks. Requests from other nodes are answered on the transport's threads, from what that thread last published and
 * from the lease table, which is built for it.
 */
@Slf4j
public final class DefaultShardos implements Shardos {

    private static final long FENCED_ANNOUNCE_RETRY_MILLIS = 1_000;

    private final Coordinator coordinator;
    private final Transport transport;
    private final ShardCount shardCount;
    private final Authenticator authenticator;
    private final ShardsListener listener;
    private final LeaseTerms leaseTerms;
    private final long tickMillis;
    private final ReleaseConfirmation releaseConfirmation;
    private final Loop loop;
    private final int selfId;
    private final Silences silences;
    private final Succession succession;
    private final OwnLease ownLease;
    private final Releases releases;
    private final LeaderRole leaderRole;
    private final FollowerRole followerRole;

    private volatile Assignment current;
    private volatile boolean closed;
    private int[] reportedShards;
    private Member declared;

    public DefaultShardos(ShardosSettings settings) {
        this(settings, null, null);
    }

    /**
     * @param loop   the simulation's clock instead of a thread of its own, or null
     * @param random a seeded source for session ids, so a simulated run repeats exactly, or null
     */
    DefaultShardos(ShardosSettings settings, Loop loop, Random random) {
        requireValid(settings);
        this.coordinator = settings.coordinator();
        this.transport = settings.transport();
        this.shardCount = settings.shardCount();
        this.authenticator = settings.unauthenticated()
                ? Authenticator.disabled()
                : Authenticator.hmac(settings.secretAlgorithm(), settings.secrets());
        this.listener = settings.listener();
        this.leaseTerms = LeaseTerms.of(settings);
        this.tickMillis = leaseTerms.leased() ? leaseTerms.renewalMillis() : FENCED_ANNOUNCE_RETRY_MILLIS;
        this.releaseConfirmation = settings.releaseConfirmation();
        this.selfId = coordinator.selfId();
        this.loop = loop != null ? loop : new ThreadLoop("shardos-" + selfId);
        Random sessionIds = random != null ? random : new SecureRandom();
        this.silences = new Silences(this.loop, settings.silenceGrace());
        this.succession = new Succession();
        this.ownLease = new OwnLease(this.loop, this::refresh);
        this.releases = new Releases(selfId);
        this.leaderRole = new LeaderRole(this, settings, leaseTerms, authenticator, this.loop, sessionIds, silences);
        this.followerRole = new FollowerRole(this, settings, leaseTerms, authenticator, this.loop, sessionIds, leaderRole,
                ownLease, releases);
        this.reportedShards = Shards.NONE;
        this.declared = Member.of(selfId, settings.weight(), settings.zone());
    }

    private static void requireValid(ShardosSettings settings) {
        long leaseMillis = settings.leaseDuration().toMillis();
        if (leaseMillis < 1 || leaseMillis > Assignment.MAX_LEASE_MILLIS) {
            throw new IllegalArgumentException("leaseDuration must be 1ms to 2^32ms, but was " + settings.leaseDuration());
        }
        if (settings.leaseDrift() < 0 || settings.leaseDrift() > 1) {
            throw new IllegalArgumentException("leaseDrift must be 0 to 1, but was " + settings.leaseDrift());
        }
        if (settings.silenceGrace().isNegative() || settings.silenceGrace().isZero()) {
            throw new IllegalArgumentException("silenceGrace must be positive, but was " + settings.silenceGrace());
        }
        if (settings.unauthenticated() && !settings.secrets().isEmpty()) {
            throw new IllegalArgumentException("secrets were given to unauthenticated settings; choose one");
        }
        if (!settings.unauthenticated() && settings.secrets().isEmpty()) {
            throw new IllegalStateException("choose a secret or unauthenticated: without a secret, anyone who can"
                    + " reach a node can decide which shards it owns, so it is never the silent default");
        }
    }

    @Override
    public void start() {
        transport.start(Node.self(selfId), this::answer);
        coordinator.listen(new Events());
        loop.execute(this::tick);
    }

    @Override
    public void close() {
        closed = true;
        loop.shutdown();
        transport.close();
        int[] stopped = reportedShards;
        reportedShards = Shards.NONE;
        Assignment assignment = current;
        if (stopped.length > 0 && assignment != null) {
            try {
                listener.onShardsChanged(Shards.NONE, stopped, assignment.epoch());
            } catch (RuntimeException failure) {
                log.error("a shards listener threw on closing; the node is closed regardless", failure);
            }
        }
    }

    @Override
    public Optional<Assignment> assignment() {
        return Optional.ofNullable(current);
    }

    @Override
    public Optional<Epoch> epoch() {
        return assignment().map(Assignment::epoch);
    }

    @Override
    public Optional<Ownership> ownership(int shard) {
        Assignment assignment = current;
        if (assignment == null) {
            return Optional.empty();
        }
        int owner = assignment.owner(shard).orElse(Assignment.NOBODY);
        boolean mine = owner == selfId && Shards.contains(ownedUnder(assignment), shard);
        return Optional.of(new Ownership(shard, owner, mine, assignment.epoch()));
    }

    @Override
    public Optional<Ownership> ownership(String key) {
        return ownership(shardCount.shardOf(key));
    }

    @Override
    public boolean owns(int shard) {
        return ownership(shard).map(Ownership::isMine).orElse(false);
    }

    @Override
    public boolean owns(String key) {
        return owns(shardCount.shardOf(key));
    }

    @Override
    public OptionalInt owner(String key) {
        Assignment assignment = current;
        return assignment == null ? OptionalInt.empty() : assignment.owner(shardCount.shardOf(key));
    }

    @Override
    public int[] ownedShards() {
        Assignment assignment = current;
        return assignment == null ? Shards.NONE : ownedUnder(assignment);
    }

    @Override
    public Optional<Duration> leaseRemaining() {
        Assignment assignment = current;
        if (!leaseTerms.leased() || assignment == null || closed) {
            return Optional.empty();
        }
        long left = leaseExpiry(assignment) - loop.nowNanos();
        return left > 0 ? Optional.of(Duration.ofNanos(left)) : Optional.empty();
    }

    @Override
    public void declare(int weight, String zone) {
        Member next = Member.of(selfId, weight, zone);
        loop.execute(() -> {
            declared = next;
            if (leaderRole.isLeading()) {
                leaderRole.declared(next);
            } else {
                followerRole.announceSoon();
                followerRole.pump();
            }
        });
    }

    @Override
    public void released(int shard) {
        shardCount.requireShard(shard);
        loop.execute(() -> confirm(shard));
    }

    Assignment current() {
        return current;
    }

    Member declared() {
        return declared;
    }

    /**
     * The shards this node may act on under an assignment. A leader that has caught up and planned holds a lease from
     * its quorum's last confirmation, because nobody can renew it for it. Any other node, a new leader still catching
     * up included, holds what its last renewal validated: the shards it owned in the epoch it renewed on, of which it
     * keeps those still assigned to it now. A shard it gains waits for the next renewal, so no node can act on a shard
     * by holding an assignment already outdated for it. Callable from any thread.
     */
    private int[] ownedUnder(Assignment assignment) {
        if (closed) {
            return Shards.NONE;
        }
        int[] assigned = assignment.ownedBy(selfId);
        if (!leaseTerms.leased()) {
            return assigned;
        }
        if (loop.nowNanos() >= leaseExpiry(assignment)) {
            return Shards.NONE;
        }
        return leaderRole.isPlanning() ? assigned : Shards.both(assigned, ownLease.shards());
    }

    private long leaseExpiry(Assignment assignment) {
        if (!leaderRole.isPlanning()) {
            return ownLease.expiresAt();
        }
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        return confirmedAt.isPresent()
                ? confirmedAt.getAsLong() + TimeUnit.MILLISECONDS.toNanos(assignment.leaseMillis())
                : Long.MIN_VALUE;
    }

    /**
     * A leader catching up cannot renew with itself, so it gives itself what it answers others: an unbroken lease
     * continues from its last quorum confirmation.
     */
    private void continueOwnLeaseWhileCatchingUp() {
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        if (leaderRole.isCatchingUp() && confirmedAt.isPresent()) {
            ownLease.continueIfUnbrokenAt(confirmedAt.getAsLong(), confirmedAt.getAsLong() + leaseTerms.nanosUnder(current));
        }
    }

    void apply(Assignment next) {
        current = next;
        followerRole.renewSoon();
        log.info("node {} applied {}: {} shards assigned to it", selfId, next.epoch(), next.ownedBy(selfId).length);
        refresh();
        followerRole.pump();
    }

    /**
     * An assignment this node published as the leader, which supersedes any it was still fetching.
     */
    void applyPublished(Assignment published) {
        followerRole.stopFetching();
        apply(published);
    }

    /**
     * Tells the listener which shards this node gained and lost since it was last told, counting a shard as this
     * node's only while its lease is live; then confirms, if it is up to shardos, every shard it is releasing.
     */
    void refresh() {
        Assignment assignment = current;
        if (assignment == null) {
            return;
        }
        int[] owned = ownedUnder(assignment);
        report(assignment.epoch(), owned);
        if (!leaseTerms.leased()) {
            return;
        }
        releases.track(assignment);
        if (releaseConfirmation == ReleaseConfirmation.AUTOMATIC) {
            shardCount.shards()
                    .filter(shard -> assignment.isBeingReleasedBy(shard, selfId) && !Shards.contains(owned, shard))
                    .forEach(this::confirm);
        }
    }

    private void report(Epoch epoch, int[] owned) {
        int[] acquired = Shards.without(owned, reportedShards);
        int[] released = Shards.without(reportedShards, owned);
        reportedShards = owned;
        if (acquired.length == 0 && released.length == 0) {
            return;
        }
        log.info("node {} under {}: {} shards, {} acquired, {} released", selfId, epoch, owned.length, acquired.length,
                released.length);
        try {
            listener.onShardsChanged(acquired, released, epoch);
        } catch (RuntimeException failure) {
            log.error("a shards listener threw on {}; the change is applied regardless", epoch, failure);
        }
    }

    private void confirm(int shard) {
        Assignment assignment = current;
        if (assignment == null || !assignment.isBeingReleasedBy(shard, selfId) || !releases.confirm(shard)) {
            return;
        }
        if (leaderRole.isLeading()) {
            leaderRole.releasedItself(shard);
        } else {
            releases.queue(shard);
            followerRole.pump();
        }
    }

    private void tick() {
        followerRole.tick();
        continueOwnLeaseWhileCatchingUp();
        refresh();
        followerRole.pump();
        loop.schedule(this::tick, tickMillis);
    }

    private byte[] answer(byte[] signed) {
        Protocol.Request request;
        try {
            request = Protocol.readRequest(authenticator.verify(signed));
        } catch (IllegalArgumentException refused) {
            log.debug("refused a request: {}", refused.getMessage());
            return authenticator.sign(Protocol.bare(Protocol.AnswerKind.REFUSED));
        }
        if (request.kind() != Protocol.RequestKind.HELD) {
            return leaderRole.answer(request);
        }
        Assignment assignment = current;
        return authenticator.sign(assignment == null ? Protocol.bare(Protocol.AnswerKind.NONE_YET)
                : Protocol.assignment(AssignmentCodec.encode(assignment)));
    }

    private void leadershipChanged(Optional<Node> next, long term) {
        boolean selfLeads = next.map(Node::isSelf).orElse(false);
        // A node re-elected in a new term starts its bookkeeping afresh, so the same leader in a new term is a change.
        if (!next.equals(Optional.ofNullable(followerRole.leader())) || selfLeads != leaderRole.isLeading()
                || !succession.isCurrent(term)) {
            OptionalInt previousLeaderLeft = succession.advance(next, term);
            followerRole.follow(next.filter(node -> !node.isSelf()).orElse(null), term);
            releases.requeueAll();
            if (selfLeads) {
                releases.forgetUnsent();
                leaderRole.lead(term, previousLeaderLeft, releases.confirmed());
            }
        }
        if (!selfLeads) {
            leaderRole.stepDown();
        }
        refresh();
        followerRole.pump();
    }

    private void memberGone(String reason) {
        leaderRole.replan(reason);
        leaderRole.planOnceCaughtUp();
    }

    /**
     * Hands every event to the shardos thread, so the coordinator's own thread is never held.
     */
    private final class Events implements CoordinatorListener {

        @Override
        public void onLeadership(Optional<Node> leader, long term) {
            loop.execute(() -> {
                if (succession.acceptIfNewest(term)) {
                    leadershipChanged(leader, term);
                }
            });
        }

        @Override
        public void onPublished(Node leader, Epoch epoch) {
            loop.execute(() -> followerRole.published(leader, epoch));
        }

        @Override
        public void onDeparted(int nodeId) {
            loop.execute(() -> {
                succession.departed(nodeId);
                leaderRole.departed(nodeId);
                if (silences.departed(nodeId)) {
                    memberGone("saw node " + nodeId + " leave");
                }
            });
        }

        @Override
        public void onUnreachable(int nodeId) {
            loop.execute(() -> silences.unreachable(nodeId,
                    () -> memberGone("lost node " + nodeId + " after " + silences.grace().toMillis() + "ms of silence")));
        }

        @Override
        public void onReachable(int nodeId) {
            loop.execute(() -> {
                if (silences.reachable(nodeId)) {
                    leaderRole.replan("saw node " + nodeId + " come back");
                }
            });
        }
    }
}
