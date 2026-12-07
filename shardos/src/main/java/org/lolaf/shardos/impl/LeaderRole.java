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

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;
import org.lolaf.shardos.api.Assignment;
import org.lolaf.shardos.api.Coordinator;
import org.lolaf.shardos.api.Epoch;
import org.lolaf.shardos.api.Handover;
import org.lolaf.shardos.api.Member;
import org.lolaf.shardos.api.Node;
import org.lolaf.shardos.api.Placement;
import org.lolaf.shardos.api.ShardCount;
import org.lolaf.shardos.api.ShardosSettings;
import org.lolaf.shardos.api.Transport;

/**
 * The leader's side of a node: planning and publishing assignments, and answering followers.
 *
 * <p>With an acknowledged handover, a new leader first catches up: it waits until every member has renewed or run out
 * its lease, and adopts the newest assignment any of them holds, before it plans. Until then it vouches for no shard.
 * Its state changes on the shardos thread; followers are answered on the transport's threads.
 */
@Slf4j
final class LeaderRole {

    private static final long ADOPTION_RETRY_MILLIS = 50;
    // Roughly one election heartbeat, after which the quorum has confirmed the leadership again.
    private static final long LAPSED_LEASE_RECHECK_MILLIS = 10;

    private enum Phase {
        FOLLOWING,
        /**
         * Leading, but not yet sure of the newest assignment any owner acts on.
         */
        CATCHING_UP,
        PLANNING
    }

    private final DefaultShardos shardos;
    private final Coordinator coordinator;
    private final Transport transport;
    private final Authenticator authenticator;
    private final Placement placement;
    private final ShardCount shardCount;
    private final Handover handover;
    private final LeaseTerms leaseTerms;
    private final Loop loop;
    private final Silences silences;
    private final int selfId;
    private final Leases leases;
    private final Sessions sessions;
    private final History history;
    private final Map<Integer, Member> declaredMembers;

    private volatile Phase phase;
    private volatile Assignment leaderView;
    private volatile byte[] signedAssignment;

    private long term;
    private boolean termNotYetPublished;
    private long replanAt;
    private boolean adopting;

    LeaderRole(DefaultShardos shardos, ShardosSettings settings, LeaseTerms leaseTerms, Authenticator authenticator,
               Loop loop, Random sessionIds, Silences silences) {
        this.shardos = shardos;
        this.coordinator = settings.coordinator();
        this.transport = settings.transport();
        this.authenticator = authenticator;
        this.placement = settings.placement();
        this.shardCount = settings.shardCount();
        this.handover = settings.handover();
        this.leaseTerms = leaseTerms;
        this.loop = loop;
        this.silences = silences;
        this.selfId = coordinator.selfId();
        this.leases = new Leases(leaseTerms);
        this.sessions = new Sessions(sessionIds);
        this.history = new History();
        this.declaredMembers = new ConcurrentHashMap<>();
        this.phase = Phase.FOLLOWING;
        this.replanAt = Long.MAX_VALUE;
    }

    /**
     * Callable from any thread.
     */
    boolean isLeading() {
        return phase != Phase.FOLLOWING;
    }

    /**
     * Leading, and done catching up. Callable from any thread.
     */
    boolean isPlanning() {
        return phase == Phase.PLANNING;
    }

    boolean isCatchingUp() {
        return phase == Phase.CATCHING_UP;
    }

    /**
     * @param confirmedReleases the shards this node confirmed releasing, which the new leadership counts released at
     *                          once
     */
    void lead(long term, OptionalInt previousLeaderLeft, Collection<Integer> confirmedReleases) {
        phase = Phase.CATCHING_UP;
        this.term = term;
        Assignment current = shardos.current();
        declaredMembers.clear();
        if (current != null) {
            current.members().forEach(member -> declaredMembers.put(member.id(), member));
        }
        declaredMembers.put(selfId, shardos.declared());
        if (!leaseTerms.leased()) {
            phase = Phase.PLANNING;
            replan("leads term " + term);
            return;
        }
        leases.elected(loop.nowNanos(), coordinator.nodes().stream().map(Node::id).collect(Collectors.toList()),
                previousLeaderLeft);
        confirmedReleases.forEach(shard -> leases.recordRelease(shard, selfId));
        leaderView = current;
        if (current != null) {
            history.remember(current);
        }
        long wait = leaseTerms.driftedMillis();
        log.info("node {} leads term {}; waiting for every member to renew, or {}ms, before planning", selfId, term, wait);
        loop.schedule(this::planOnceCaughtUp, wait + 1);
        planOnceCaughtUp();
    }

    void stepDown() {
        if (phase == Phase.FOLLOWING) {
            return;
        }
        phase = Phase.FOLLOWING;
        signedAssignment = null;
        leaderView = null;
        sessions.clear();
    }

    void declared(Member member) {
        declaredMembers.put(selfId, member);
        replan("declared weight " + member.weight() + " in zone " + member.zone());
    }

    void releasedItself(int shard) {
        leases.recordRelease(shard, selfId);
        loop.execute(() -> replan("released shard " + shard + " itself"));
    }

    void departed(int nodeId) {
        leases.departed(nodeId);
    }

    /**
     * A new leader plans only once it knows the newest assignment any live owner may act on: every member has renewed,
     * saying what it holds, or has run out its lease. Planning from an older one could hand a shard back to a node that
     * already released it.
     */
    void planOnceCaughtUp() {
        if (phase != Phase.CATCHING_UP) {
            return;
        }
        long now = loop.nowNanos();
        for (Node node : coordinator.nodes()) {
            // A member counted gone is waited for too: being gone is a verdict on membership, not proof that it
            // stopped acting under a lease the previous leader granted. Refused, it runs that lease out.
            if (node.id() != selfId && !leases.reported(node.id()) && !leases.expired(node.id(), now)) {
                return;
            }
        }
        Optional<Leases.Held> newest = leases.newestHeld();
        Assignment known = leaderView;
        if (newest.isPresent() && (known == null || newest.get().epoch().isAfter(known.epoch()))) {
            adopt(newest.get());
            return;
        }
        phase = Phase.PLANNING;
        termNotYetPublished = true;
        replan("leads term " + term);
    }

    private void adopt(Leases.Held newest) {
        Optional<Node> holder = coordinator.nodes().stream().filter(node -> node.id() == newest.nodeId()).findFirst();
        if (holder.isEmpty() || adopting) {
            return;
        }
        adopting = true;
        transport.request(holder.get(), authenticator.sign(Protocol.held(selfId)))
                .whenComplete((signed, failure) -> loop.execute(
                        () -> adopted(newest, failure == null ? decodeAssignment(signed) : Optional.empty())));
    }

    private void adopted(Leases.Held newest, Optional<Assignment> answered) {
        adopting = false;
        answered.filter(assignment -> assignment.epoch().equals(newest.epoch())).ifPresent(adopted -> {
            history.remember(adopted);
            leaderView = adopted;
            log.info("node {} adopted {} from node {}, newer than what it held", selfId, adopted.epoch(), newest.nodeId());
            Assignment current = shardos.current();
            if (current == null || adopted.epoch().isAfter(current.epoch())) {
                shardos.apply(adopted);
            }
        });
        loop.schedule(this::planOnceCaughtUp, answered.isPresent() ? 0 : ADOPTION_RETRY_MILLIS);
    }

    private Optional<Assignment> decodeAssignment(byte[] signed) {
        try {
            Protocol.Answer answer = Protocol.readAnswer(authenticator.verify(signed));
            return answer.kind() == Protocol.AnswerKind.ASSIGNMENT
                    ? Optional.of(AssignmentCodec.decode(answer.payload())) : Optional.empty();
        } catch (IllegalArgumentException bad) {
            return Optional.empty();
        }
    }

    /**
     * Places the shards over the members still present, stages the move with an acknowledged handover, and publishes
     * whatever changed. Only the leader plans, and with an acknowledged handover only once it has caught up.
     */
    void replan(String reason) {
        if (phase != Phase.PLANNING) {
            return;
        }
        List<Member> members = presentMembers();
        Assignment current = leaseTerms.leased() ? leaderView : shardos.current();
        Assignment target = placement.place(Epoch.of(term, 0), shardCount, members, Optional.ofNullable(current));
        long now = loop.nowNanos();
        Assignment staged = target;
        if (leaseTerms.leased() && current != null) {
            staged = HandoverPlan.stage(current, target, leases::isReleased, this::lapsedBeforeLastConfirmation).build();
            if (staged.hasSameShardsAs(current) && current.members().equals(members) && !termNotYetPublished) {
                scheduleReplan(current, now);
                return;
            }
        }
        publish(staged, members, reason).ifPresent(published -> scheduleReplan(published, now));
    }

    private List<Member> presentMembers() {
        return coordinator.nodes().stream()
                .map(Node::id)
                .filter(nodeId -> !silences.isGone(nodeId))
                .sorted()
                .map(nodeId -> declaredMembers.getOrDefault(nodeId, Member.of(nodeId)))
                .collect(Collectors.toList());
    }

    private Optional<Assignment> publish(Assignment staged, List<Member> members, String reason) {
        Optional<Epoch> epoch = coordinator.publish();
        if (epoch.isEmpty()) {
            // Leadership ended between being told and publishing; the next leader plans.
            phase = Phase.FOLLOWING;
            return Optional.empty();
        }
        if (epoch.get().term() != term) {
            // The election moved on to a leadership this node has not been told of yet: what it planned belongs to the
            // old one, and the new one starts by catching up, once its event arrives.
            log.debug("node {} planned for term {} but the election is in term {}; not publishing", selfId, term,
                    epoch.get().term());
            return Optional.empty();
        }
        termNotYetPublished = false;
        Assignment published = staged.stamped(epoch.get(), handover, leaseTerms.millis(), members);
        history.remember(published);
        leaderView = published;
        signedAssignment = authenticator.sign(Protocol.assignment(AssignmentCodec.encode(published)));
        shardCount.shards().filter(shard -> published.releasing(shard).isEmpty()).forEach(leases::granted);
        log.info("node {} {} and published {} over {} members", selfId, reason, published, members.size());
        shardos.applyPublished(published);
        return Optional.of(published);
    }

    private boolean lapsedBeforeLastConfirmation(int nodeId) {
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        return nodeId != selfId && confirmedAt.isPresent() && confirmedAt.getAsLong() > leases.expiresAt(nodeId);
    }

    private void scheduleReplan(Assignment current, long now) {
        if (!leaseTerms.leased()) {
            return;
        }
        long soonest = shardCount.shards()
                .filter(shard -> current.releasing(shard).isPresent() && !current.isBeingReleasedBy(shard, selfId))
                .mapToLong(shard -> leases.expiresAt(current.releasing(shard).getAsInt()))
                .min().orElse(Long.MAX_VALUE);
        if (soonest < replanAt) {
            replanAt = soonest;
            loop.schedule(() -> {
                replanAt = Long.MAX_VALUE;
                replan("saw a lease run out");
            }, soonest > now ? TimeUnit.NANOSECONDS.toMillis(soonest - now) + 1 : LAPSED_LEASE_RECHECK_MILLIS);
        }
    }

    /**
     * Answers a follower, signed. Called on the transport's threads.
     */
    byte[] answer(Protocol.Request request) {
        byte[] published = signedAssignment;
        if (request.kind() == Protocol.RequestKind.FETCH && isLeading() && published != null) {
            return published;
        }
        return authenticator.sign(respond(request));
    }

    private byte[] respond(Protocol.Request request) {
        if (!isLeading()) {
            return Protocol.bare(Protocol.AnswerKind.NOT_LEADER);
        }
        switch (request.kind()) {
            case FETCH:
                return Protocol.bare(Protocol.AnswerKind.NONE_YET);
            case HELLO:
                return Protocol.session(request.nonce(), sessions.open(request.sender()));
            case RENEW:
                return renewal(request);
            case RELEASE:
                return release(request);
            case ANNOUNCE:
                return announcement(request);
            default:
                return refused();
        }
    }

    /**
     * A node the leader counts as gone is refused, which is how it is revoked: its lease then runs out on its own. A
     * renewal is stale when the epoch it holds is unknown here or gives it a shard the leader's view does not. A leader
     * still catching up vouches for no shard, since its view may be the older one, and answers pending: the node's
     * lease continues if unbroken, so a leader change stops nobody. Without a quorum confirmation to bound it, stale.
     */
    private byte[] renewal(Protocol.Request request) {
        int sender = request.sender();
        if (silences.isGone(sender) || !isFresh(request)) {
            return refused();
        }
        heard(request.declared());
        leases.renewed(sender, loop.nowNanos(), request.epoch());
        loop.execute(() -> {
            planOnceCaughtUp();
            replan("heard node " + sender + " renew");
        });
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        if (confirmedAt.isEmpty()) {
            return echo(Protocol.AnswerKind.STALE, request);
        }
        long confirmedAgo = Math.max(0, loop.nowNanos() - confirmedAt.getAsLong());
        boolean planning = isPlanning();
        if (request.epoch() == null || (planning && claimsStillHold(sender, request.epoch()))) {
            return Protocol.lease(Protocol.AnswerKind.RENEWED, request.session(), request.sequence(), confirmedAgo);
        }
        if (!planning) {
            return Protocol.lease(Protocol.AnswerKind.PENDING, request.session(), request.sequence(), confirmedAgo);
        }
        return echo(Protocol.AnswerKind.STALE, request);
    }

    private boolean claimsStillHold(int sender, Epoch heldEpoch) {
        Optional<Assignment> held = history.get(heldEpoch);
        Assignment known = leaderView;
        if (held.isEmpty() || known == null) {
            return false;
        }
        return Arrays.stream(held.get().ownedBy(sender))
                .allMatch(shard -> known.isOwnedBy(shard, sender) || known.isBeingReleasedBy(shard, sender));
    }

    /**
     * A leader still catching up may not yet know the assignment the release answers, so it says stale and the node
     * sends it again later; once it has planned, its view is the newest there is, and a release it does not match is
     * obsolete.
     */
    private byte[] release(Protocol.Request request) {
        int sender = request.sender();
        if (!isFresh(request)) {
            return refused();
        }
        if (!isPlanning()) {
            return echo(Protocol.AnswerKind.STALE, request);
        }
        Assignment known = leaderView;
        for (int shard : request.shards()) {
            if (known != null && shard < shardCount.value() && known.isBeingReleasedBy(shard, sender)) {
                leases.recordRelease(shard, sender);
            }
        }
        loop.execute(() -> replan("heard node " + sender + " release"));
        return echo(Protocol.AnswerKind.RELEASED, request);
    }

    private byte[] announcement(Protocol.Request request) {
        if (!isFresh(request)) {
            return refused();
        }
        heard(request.declared());
        return echo(Protocol.AnswerKind.ANNOUNCED, request);
    }

    private boolean isFresh(Protocol.Request request) {
        return sessions.accept(request.sender(), request.session(), request.sequence());
    }

    private static byte[] refused() {
        return Protocol.bare(Protocol.AnswerKind.REFUSED);
    }

    private static byte[] echo(Protocol.AnswerKind kind, Protocol.Request request) {
        return Protocol.echo(kind, request.session(), request.sequence());
    }

    private void heard(Member declared) {
        if (!declared.equals(declaredMembers.put(declared.id(), declared))) {
            loop.execute(() -> replan("heard node " + declared.id() + " declare weight " + declared.weight()
                    + " in zone " + declared.zone()));
        }
    }
}
