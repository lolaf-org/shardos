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
import java.util.Arrays;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;

import lombok.extern.slf4j.Slf4j;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Coordinator;
import org.lolaf.shardos.api.CoordinatorListener;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Handover;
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
 * Holds the assignment in force and tells the listener what it means for this node; {@link Leading} and
 * {@link Following} do the talking.
 *
 * <p>Every change of state happens on one thread of its own, fed by the coordinator's events, so the logic takes no
 * locks. Requests from other nodes are answered on the transport's threads, from what that thread last published and
 * from the lease table, which is built for it.
 */
@Slf4j
public final class DefaultShardos implements Shardos {

    // How often a fenced node retries an announcement the leader has not acknowledged.
    private static final long ANNOUNCE_RETRY_MILLIS = 1_000;

    private final Coordinator coordinator;
    private final Transport transport;
    private final ShardCount shardCount;
    private final Authenticator authenticator;
    private final ShardsListener listener;
    private final Handover handover;
    private final long leaseMillis;
    private final ReleaseConfirmation releaseConfirmation;
    private final Loop loop;
    private final int self;
    private final Silences silences;
    private final Succession succession = new Succession();
    private final OwnLease lease;
    private final Releases releases;
    private final Leading leading;
    private final Following following;

    private volatile Assignment current;
    private volatile boolean closed;
    private int[] active = new int[0];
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
        this.handover = settings.handover();
        this.leaseMillis = leaseMillis(settings);
        this.releaseConfirmation = settings.releaseConfirmation();
        this.self = coordinator.selfId();
        this.loop = loop != null ? loop : Loop.thread("shardos-" + self);
        Random sessionIds = random != null ? random : new SecureRandom();
        this.silences = new Silences(this.loop, settings.silenceGrace());
        this.lease = new OwnLease(this.loop, this::refresh);
        this.releases = new Releases(self);
        this.leading = new Leading(this, settings, authenticator, this.loop, sessionIds, silences);
        this.following = new Following(this, settings, authenticator, this.loop, sessionIds, leading, lease, releases);
        this.declared = Member.of(self, settings.weight(), settings.zone());
    }

    /**
     * Zero for {@link Handover#FENCED}, which has no leases.
     */
    static long leaseMillis(ShardosSettings settings) {
        return settings.handover() == Handover.ACKNOWLEDGED ? settings.leaseDuration().toMillis() : 0;
    }

    private static void requireValid(ShardosSettings settings) {
        long leaseMillis = settings.leaseDuration().toMillis();
        if (leaseMillis < 1 || leaseMillis > 0xFFFF_FFFFL) {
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
        transport.start(Node.self(self), this::answer);
        coordinator.listen(new Events());
        loop.execute(this::tick);
    }

    @Override
    public void close() {
        closed = true;
        loop.shutdown();
        transport.close();
        int[] stopped = active;
        active = new int[0];
        Assignment assignment = current;
        if (stopped.length > 0 && assignment != null) {
            try {
                listener.onShardsChanged(new int[0], stopped, assignment.epoch());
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
        int owner = assignment.owner(shard).orElse(-1);
        boolean mine = owner == self && Arrays.binarySearch(acting(assignment), shard) >= 0;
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
        return assignment == null ? new int[0] : acting(assignment);
    }

    @Override
    public Optional<Duration> leaseRemaining() {
        Assignment assignment = current;
        if (handover != Handover.ACKNOWLEDGED || assignment == null || closed) {
            return Optional.empty();
        }
        long left = leaseExpiry(assignment) - loop.nowNanos();
        return left > 0 ? Optional.of(Duration.ofNanos(left)) : Optional.empty();
    }

    @Override
    public void declare(int weight, String zone) {
        Member next = Member.of(self, weight, zone);
        loop.execute(() -> {
            declared = next;
            if (leading.isLeading()) {
                leading.declared(next);
            } else {
                following.announceSoon();
                following.pump();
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
    private int[] acting(Assignment assignment) {
        if (closed) {
            return new int[0];
        }
        int[] assigned = assignment.ownedBy(self);
        if (handover != Handover.ACKNOWLEDGED) {
            return assigned;
        }
        if (loop.nowNanos() >= leaseExpiry(assignment)) {
            return new int[0];
        }
        if (leading.hasPlanned()) {
            return assigned;
        }
        int[] validated = lease.shards();
        return Arrays.stream(assigned).filter(shard -> Arrays.binarySearch(validated, shard) >= 0).toArray();
    }

    private long leaseExpiry(Assignment assignment) {
        if (leading.hasPlanned()) {
            OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
            return confirmedAt.isPresent() ? confirmedAt.getAsLong() + assignment.leaseMillis() * 1_000_000 : Long.MIN_VALUE;
        }
        return lease.expiresAt();
    }

    /**
     * A leader catching up cannot renew with itself, so it gives itself what it answers others: an unbroken lease
     * continues from its last quorum confirmation.
     */
    private void continueOwnLeaseWhileCatchingUp() {
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        if (!leading.isCatchingUp() || confirmedAt.isEmpty()) {
            return;
        }
        Assignment held = current;
        long leaseNanos = (held == null ? leaseMillis : held.leaseMillis()) * 1_000_000;
        lease.continueIfUnbrokenAt(confirmedAt.getAsLong(), confirmedAt.getAsLong() + leaseNanos);
    }

    void apply(Assignment next) {
        current = next;
        following.renewSoon();
        log.info("node {} applied {}: {} shards assigned to it", self, next.epoch(), next.ownedBy(self).length);
        refresh();
        following.pump();
    }

    /**
     * An assignment this node published as the leader, which supersedes any it was still fetching.
     */
    void applyPublished(Assignment published) {
        following.stopFetching();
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
        int[] now = acting(assignment);
        int[] before = active;
        int[] acquired = Arrays.stream(now).filter(shard -> Arrays.binarySearch(before, shard) < 0).toArray();
        int[] released = Arrays.stream(before).filter(shard -> Arrays.binarySearch(now, shard) < 0).toArray();
        active = now;
        if (acquired.length > 0 || released.length > 0) {
            log.info("node {} under {}: {} shards, {} acquired, {} released", self, assignment.epoch(), now.length,
                    acquired.length, released.length);
            try {
                listener.onShardsChanged(acquired, released, assignment.epoch());
            } catch (RuntimeException failure) {
                log.error("a shards listener threw on {}; the change is applied regardless", assignment.epoch(), failure);
            }
        }
        if (handover != Handover.ACKNOWLEDGED) {
            return;
        }
        releases.follow(assignment);
        if (releaseConfirmation == ReleaseConfirmation.AUTOMATIC) {
            for (int shard = 0; shard < shardCount.value(); shard++) {
                if (assignment.releasing(shard).orElse(-1) == self && Arrays.binarySearch(now, shard) < 0) {
                    confirm(shard);
                }
            }
        }
    }

    private void confirm(int shard) {
        Assignment assignment = current;
        if (assignment == null || assignment.releasing(shard).orElse(-1) != self || !releases.confirm(shard)) {
            return;
        }
        if (leading.isLeading()) {
            leading.releasedItself(shard);
        } else {
            releases.send(shard);
            following.pump();
        }
    }

    private void tick() {
        following.tick();
        continueOwnLeaseWhileCatchingUp();
        refresh();
        following.pump();
        loop.schedule(this::tick, handover == Handover.ACKNOWLEDGED ? Math.max(1, leaseMillis / 3) : ANNOUNCE_RETRY_MILLIS);
    }

    private byte[] answer(byte[] signed) {
        Protocol.Request request;
        try {
            request = Protocol.readRequest(authenticator.verify(signed));
        } catch (IllegalArgumentException refused) {
            log.debug("refused a request: {}", refused.getMessage());
            return authenticator.sign(Protocol.bare(Protocol.Kind.REFUSED));
        }
        if (request.kind() == Protocol.Kind.HELD) {
            Assignment held = current;
            return authenticator.sign(held == null ? Protocol.bare(Protocol.Kind.NONE_YET)
                    : Protocol.assignment(AssignmentCodec.encode(held)));
        }
        return leading.answer(request);
    }

    private void leadershipChanged(Optional<Node> next, long term) {
        boolean selfLeads = next.map(Node::isSelf).orElse(false);
        // A node re-elected in a new term starts its bookkeeping afresh, so the same leader in a new term is a change.
        if (!next.equals(Optional.ofNullable(following.leader())) || selfLeads != leading.isLeading()
                || !succession.isFollowed(term)) {
            OptionalInt previousLeaderLeft = succession.follow(next, term);
            following.follow(next.filter(node -> !node.isSelf()).orElse(null), term);
            releases.sendAllAgain();
            if (selfLeads) {
                releases.forgetUnsent();
                leading.lead(term, previousLeaderLeft, releases.confirmed());
            }
        }
        if (!selfLeads) {
            leading.stepDown();
        }
        refresh();
        following.pump();
    }

    /**
     * Hands every event to the shardos thread, so the coordinator's own thread is never held.
     */
    private final class Events implements CoordinatorListener {

        @Override
        public void onLeadership(Optional<Node> leader, long term) {
            loop.execute(() -> {
                if (succession.isNewest(term)) {
                    leadershipChanged(leader, term);
                }
            });
        }

        @Override
        public void onPublished(Node leader, Epoch epoch) {
            loop.execute(() -> following.published(leader, epoch));
        }

        @Override
        public void onDeparted(int node) {
            loop.execute(() -> {
                succession.departed(node);
                leading.departed(node);
                if (silences.departed(node)) {
                    leading.assign("saw node " + node + " leave");
                    leading.checkReady();
                }
            });
        }

        @Override
        public void onUnreachable(int node) {
            loop.execute(() -> silences.unreachable(node, () -> {
                leading.assign("lost node " + node + " after " + silences.grace().toMillis() + "ms of silence");
                leading.checkReady();
            }));
        }

        @Override
        public void onReachable(int node) {
            loop.execute(() -> {
                if (silences.reachable(node)) {
                    leading.assign("saw node " + node + " come back");
                }
            });
        }
    }
}
