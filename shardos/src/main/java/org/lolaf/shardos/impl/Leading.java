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

import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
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
final class Leading {

    private static final long ADOPTION_RETRY_MILLIS = 50;
    // How soon to look again for a lease that ran out before the last quorum confirmation: one heartbeat, roughly.
    private static final long CONFIRMATION_RETRY_MILLIS = 10;

    private final DefaultShardos node;
    private final Coordinator coordinator;
    private final Transport transport;
    private final Authenticator authenticator;
    private final Placement placement;
    private final ShardCount shardCount;
    private final Handover handover;
    private final long leaseMillis;
    private final double leaseDrift;
    private final Loop loop;
    private final Silences silences;
    private final int self;
    private final Leases leases;
    private final Sessions sessions;
    private final History history = new History();

    private volatile boolean leading;
    private volatile boolean planning;
    private volatile Assignment view;
    private volatile byte[] served;
    // Every member's weight and zone as this node, leading, last heard them: written on the transport's threads.
    private final Map<Integer, Member> attributes = new ConcurrentHashMap<>();

    private long term;
    // A new leadership publishes once even with nothing to move, so its term reaches every node's assignment.
    private boolean firstPlan;
    private long replanAt = Long.MAX_VALUE;
    private boolean adopting;

    Leading(DefaultShardos node, ShardosSettings settings, Authenticator authenticator, Loop loop, Random random,
            Silences silences) {
        this.node = node;
        this.coordinator = settings.coordinator();
        this.transport = settings.transport();
        this.authenticator = authenticator;
        this.placement = settings.placement();
        this.shardCount = settings.shardCount();
        this.handover = settings.handover();
        this.leaseMillis = DefaultShardos.leaseMillis(settings);
        this.leaseDrift = settings.leaseDrift();
        this.loop = loop;
        this.silences = silences;
        this.self = coordinator.selfId();
        this.leases = new Leases(leaseMillis, leaseDrift);
        this.sessions = new Sessions(random);
    }

    /**
     * Callable from any thread.
     */
    boolean isLeading() {
        return leading;
    }

    /**
     * Leading, and done catching up. Callable from any thread.
     */
    boolean hasPlanned() {
        return leading && planning;
    }

    boolean isCatchingUp() {
        return leading && !planning;
    }

    /**
     * @param confirmed the shards this node confirmed releasing, which the new leadership counts released at once
     */
    void lead(long term, OptionalInt previousLeaderLeft, Collection<Integer> confirmed) {
        leading = true;
        this.term = term;
        attributes.clear();
        Assignment inForce = node.current();
        if (inForce != null) {
            inForce.members().forEach(member -> attributes.put(member.id(), member));
        }
        attributes.put(self, node.declared());
        if (handover == Handover.FENCED) {
            planning = true;
            assign("leads term " + term);
            return;
        }
        long now = loop.nowNanos();
        leases.elected(now, coordinator.members().stream().map(Node::id).collect(Collectors.toList()),
                previousLeaderLeft);
        for (int shard : confirmed) {
            leases.released(shard, self);
        }
        Assignment held = node.current();
        view = held;
        if (held != null) {
            history.remember(held);
        }
        planning = false;
        long wait = (long) (leaseMillis * (1 + leaseDrift));
        log.info("node {} leads term {}; waiting for every member to renew, or {}ms, before planning", self, term, wait);
        loop.schedule(this::checkReady, wait + 1);
        checkReady();
    }

    void stepDown() {
        if (!leading) {
            return;
        }
        leading = false;
        planning = false;
        served = null;
        view = null;
        sessions.clear();
    }

    void declared(Member member) {
        attributes.put(self, member);
        assign("declared weight " + member.weight() + " in zone " + member.zone());
    }

    void releasedItself(int shard) {
        leases.released(shard, self);
        loop.execute(() -> assign("released shard " + shard + " itself"));
    }

    void departed(int node) {
        leases.departed(node);
    }

    /**
     * A new leader plans only once it knows the newest assignment any live owner may act on: every member has renewed,
     * saying what it holds, or has run out its lease. Planning from an older one could hand a shard back to a node that
     * already released it.
     */
    void checkReady() {
        if (!leading || planning || handover != Handover.ACKNOWLEDGED) {
            return;
        }
        long now = loop.nowNanos();
        for (Node member : coordinator.members()) {
            int id = member.id();
            // A member counted gone is waited for too: being gone is a verdict on membership, not proof that it
            // stopped acting under a lease the previous leader granted. Refused, it runs that lease out.
            if (id != self && !leases.reported(id) && !leases.expired(id, now)) {
                return;
            }
        }
        Optional<Map.Entry<Integer, Epoch>> newest = leases.newestHeld();
        Assignment known = view;
        if (newest.isPresent() && (known == null || newest.get().getValue().isAfter(known.epoch()))) {
            adopt(newest.get().getKey(), newest.get().getValue());
            return;
        }
        planning = true;
        firstPlan = true;
        assign("leads term " + term);
    }

    private void adopt(int holder, Epoch epoch) {
        Node from = coordinator.members().stream().filter(member -> member.id() == holder).findFirst().orElse(null);
        if (from == null || adopting) {
            return;
        }
        adopting = true;
        transport.request(from, authenticator.sign(Protocol.held(self))).whenComplete((signed, failure) -> loop.execute(() -> {
            adopting = false;
            Assignment adopted = failure == null ? decodeAssignment(signed) : null;
            if (adopted != null && adopted.epoch().equals(epoch)) {
                history.remember(adopted);
                view = adopted;
                log.info("node {} adopted {} from node {}, newer than what it held", self, epoch, holder);
                Assignment held = node.current();
                if (held == null || adopted.epoch().isAfter(held.epoch())) {
                    node.apply(adopted);
                }
            }
            loop.schedule(this::checkReady, adopted != null ? 0 : ADOPTION_RETRY_MILLIS);
        }));
    }

    private Assignment decodeAssignment(byte[] signed) {
        try {
            Protocol.Answer answer = Protocol.readAnswer(authenticator.verify(signed));
            return answer.kind() == Protocol.Kind.ASSIGNMENT ? AssignmentCodec.decode(answer.payload()) : null;
        } catch (IllegalArgumentException bad) {
            return null;
        }
    }

    /**
     * Places the shards over the members still present, stages the move with an acknowledged handover, and publishes
     * whatever changed. Only the leader assigns, and with an acknowledged handover only once it is ready.
     */
    void assign(String why) {
        if (!leading || !planning) {
            return;
        }
        List<Member> members = coordinator.members().stream()
                .filter(member -> !silences.isGone(member.id()))
                .map(member -> attributes.getOrDefault(member.id(), Member.of(member.id())))
                .sorted(Comparator.comparingInt(Member::id))
                .collect(Collectors.toList());
        Assignment base = handover == Handover.ACKNOWLEDGED ? view : node.current();
        Assignment target = placement.place(Epoch.of(term, 0), shardCount, members, Optional.ofNullable(base));
        Assignment next = target;
        long now = loop.nowNanos();
        if (handover == Handover.ACKNOWLEDGED && base != null) {
            next = HandoverPlan.stage(base, target, leases::isReleased, member -> member != self && confirmedSinceExpiry(member))
                    .build();
            if (HandoverPlan.sameShards(next, base) && base.members().equals(members) && !firstPlan) {
                scheduleReplan(base, now);
                return;
            }
        }
        Optional<Epoch> epoch = coordinator.publish();
        if (epoch.isEmpty()) {
            // Leadership ended between being told and publishing; the next leader assigns.
            leading = false;
            planning = false;
            return;
        }
        if (epoch.get().term() != term) {
            // The election moved on to a leadership this node has not been told of yet: what it planned belongs to the
            // old one, and the new one starts by catching up, once its event arrives.
            log.debug("node {} planned for term {} but the election is in term {}; not publishing", self, term,
                    epoch.get().term());
            return;
        }
        firstPlan = false;
        Assignment published = next.stamped(epoch.get(), handover, leaseMillis, members);
        history.remember(published);
        view = published;
        served = authenticator.sign(Protocol.assignment(AssignmentCodec.encode(published)));
        for (int shard = 0; shard < shardCount.value(); shard++) {
            if (published.releasing(shard).isEmpty()) {
                leases.granted(shard);
            }
        }
        log.info("node {} {} and published {} over {} members", self, why, published, members.size());
        node.applyPublished(published);
        scheduleReplan(published, now);
    }

    private boolean confirmedSinceExpiry(int member) {
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        return confirmedAt.isPresent() && confirmedAt.getAsLong() > leases.expiresAt(member);
    }

    private void scheduleReplan(Assignment base, long now) {
        if (handover != Handover.ACKNOWLEDGED) {
            return;
        }
        long soonest = Long.MAX_VALUE;
        for (int shard = 0; shard < shardCount.value(); shard++) {
            OptionalInt holder = base.releasing(shard);
            if (holder.isPresent() && holder.getAsInt() != self) {
                soonest = Math.min(soonest, leases.expiresAt(holder.getAsInt()));
            }
        }
        if (soonest < replanAt) {
            replanAt = soonest;
            loop.schedule(() -> {
                replanAt = Long.MAX_VALUE;
                assign("saw a lease run out");
            }, soonest > now ? (soonest - now) / 1_000_000 + 1 : CONFIRMATION_RETRY_MILLIS);
        }
    }

    /**
     * Answers a follower, signed. Called on the transport's threads.
     */
    byte[] answer(Protocol.Request request) {
        if (!leading) {
            return authenticator.sign(Protocol.bare(Protocol.Kind.NOT_LEADER));
        }
        switch (request.kind()) {
            case FETCH: {
                byte[] signed = served;
                return signed != null ? signed : authenticator.sign(Protocol.bare(Protocol.Kind.NONE_YET));
            }
            case HELLO:
                return authenticator.sign(Protocol.session(request.nonce(), sessions.open(request.sender())));
            case RENEW:
                return authenticator.sign(renewal(request));
            case RELEASE:
                return authenticator.sign(release(request));
            case ANNOUNCE:
                return authenticator.sign(announcement(request));
            default:
                return authenticator.sign(Protocol.bare(Protocol.Kind.REFUSED));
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
        if (silences.isGone(sender) || !sessions.accept(sender, request.session(), request.sequence())) {
            return Protocol.bare(Protocol.Kind.REFUSED);
        }
        heard(request.declared());
        leases.renewed(sender, loop.nowNanos(), request.epoch());
        loop.execute(() -> {
            checkReady();
            assign("heard node " + sender + " renew");
        });
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        if (confirmedAt.isEmpty()) {
            return Protocol.echo(Protocol.Kind.STALE, request.session(), request.sequence());
        }
        long confirmedAgo = Math.max(0, loop.nowNanos() - confirmedAt.getAsLong());
        if (request.epoch() == null || (planning && claimsStillHold(sender, request.epoch()))) {
            return Protocol.lease(Protocol.Kind.RENEWED, request.session(), request.sequence(), confirmedAgo);
        }
        if (!planning) {
            return Protocol.lease(Protocol.Kind.PENDING, request.session(), request.sequence(), confirmedAgo);
        }
        return Protocol.echo(Protocol.Kind.STALE, request.session(), request.sequence());
    }

    private boolean claimsStillHold(int sender, Epoch heldEpoch) {
        Optional<Assignment> held = history.get(heldEpoch);
        Assignment known = view;
        if (held.isEmpty() || known == null) {
            return false;
        }
        for (int shard : held.get().ownedBy(sender)) {
            if (known.owner(shard).orElse(-1) != sender && known.releasing(shard).orElse(-1) != sender) {
                return false;
            }
        }
        return true;
    }

    /**
     * A leader still catching up may not yet know the assignment the release answers, so it says stale and the node
     * sends it again later; once it has planned, its view is the newest there is, and a release it does not match is
     * obsolete.
     */
    private byte[] release(Protocol.Request request) {
        int sender = request.sender();
        if (!sessions.accept(sender, request.session(), request.sequence())) {
            return Protocol.bare(Protocol.Kind.REFUSED);
        }
        if (!planning) {
            return Protocol.echo(Protocol.Kind.STALE, request.session(), request.sequence());
        }
        Assignment known = view;
        for (int shard : request.shards()) {
            if (known != null && shard < shardCount.value() && known.releasing(shard).orElse(-1) == sender) {
                leases.released(shard, sender);
            }
        }
        loop.execute(() -> assign("heard node " + sender + " release"));
        return Protocol.echo(Protocol.Kind.RELEASED, request.session(), request.sequence());
    }

    private byte[] announcement(Protocol.Request request) {
        if (!sessions.accept(request.sender(), request.session(), request.sequence())) {
            return Protocol.bare(Protocol.Kind.REFUSED);
        }
        heard(request.declared());
        return Protocol.echo(Protocol.Kind.ANNOUNCED, request.session(), request.sequence());
    }

    private void heard(Member member) {
        if (!member.equals(attributes.put(member.id(), member))) {
            loop.execute(() -> assign("heard node " + member.id() + " declare weight " + member.weight() + " in zone "
                    + member.zone()));
        }
    }
}
