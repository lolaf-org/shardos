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
import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

/**
 * A node's view of the cluster's shards: built from a coordinator and a transport, started once, stopped once.
 *
 * <p>Every change of state happens on one thread of its own, fed by the coordinator's events, so the logic takes no
 * locks. Requests from other nodes are answered on the transport's threads, from what that thread last published and
 * from the lease table, which is built for it.
 */
@Slf4j
public final class Shardos implements AutoCloseable {

    private static final long FIRST_RETRY_MILLIS = 50;
    private static final long LAST_RETRY_MILLIS = 2_000;
    private static final int HISTORY = 64;
    // How soon to look again for a lease that ran out before the last quorum confirmation: one heartbeat, roughly.
    private static final long CONFIRMATION_RETRY_MILLIS = 10;
    // How often a fenced node retries an announcement the leader has not acknowledged.
    private static final long ANNOUNCE_RETRY_MILLIS = 1_000;

    private final Coordinator coordinator;
    private final Transport transport;
    private final ShardCount shardCount;
    private final Placement placement;
    private final Authenticator authenticator;
    private final ShardsListener listener;
    private final Duration silenceGrace;
    private final Handover handover;
    private final long leaseMillis;
    private final double leaseDrift;
    private final ReleaseConfirmation releaseConfirmation;
    private final Sessions sessions;
    private final Random random;
    private final Loop loop;
    private final int self;

    // Read on any thread.
    private volatile boolean leading;
    private volatile byte[] servedAssignment;
    private volatile Assignment current;
    private volatile Grant grant;
    private final Set<Integer> gone = ConcurrentHashMap.newKeySet();
    private final Map<Epoch, Assignment> known = new ConcurrentHashMap<>();
    private volatile Assignment leaderView;
    private volatile boolean planning;
    private final Leases leases;
    // Every member's weight and zone as this node, leading, last heard them: written on the transport's threads.
    private final Map<Integer, Member> attributes = new ConcurrentHashMap<>();

    // The shardos thread only.
    private Epoch wanted;
    private int attempts;
    private long leadingTerm;
    private final Map<Integer, Long> silentSince = new HashMap<>();
    private long silences;
    private int[] active = new int[0];
    private volatile boolean closed;
    private final Set<Integer> confirmed = new HashSet<>();
    private final Set<Integer> toConfirm = new TreeSet<>();
    private Epoch confirmationsSentFor;
    private Node leader;
    private long session;
    private long sequence;
    private boolean inFlight;
    private boolean renewDue;
    private boolean announceDue;
    private Member declared;
    private boolean releaseDeferred;
    private boolean inFlightAdoption;
    // A new leadership publishes once even with nothing to move, so its term reaches every node's assignment.
    private boolean firstPlan;
    private long currentLeaderTerm;
    private long followedTerm = -1;
    private int lastLeader = -1;
    private long lastLeaderTerm;
    private long leaderLeftInTerm = -1;
    private long replanAt = Long.MAX_VALUE;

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
        this.leaseDrift = builder.leaseDrift;
        this.releaseConfirmation = builder.releaseConfirmation;
        this.self = coordinator.selfId();
        this.loop = builder.loop != null ? builder.loop : Loop.thread("shardos-" + self);
        this.random = builder.random != null ? builder.random : new SecureRandom();
        this.sessions = new Sessions(random);
        this.leases = new Leases(leaseMillis, leaseDrift);
        this.declared = Member.of(self, builder.weight, builder.zone);
    }

    public static Builder builder() {
        return new Builder();
    }

    public void start() {
        transport.start(Node.self(self), this::answer);
        coordinator.listen(new Events());
        loop.execute(this::tick);
    }

    /**
     * Stops this node acting before returning: it owns nothing from then on, and the listener is told every shard it
     * acted on is released. Close it before the coordinator, because a leader counts a departed node's lease as
     * expired at once.
     */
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

    // ------------------------------------------------------------------ what the application reads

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
     * Who owns a shard and the epoch that says so, read together; with an acknowledged handover, a shard is this
     * node's only while its lease is live. Before the first assignment, empty.
     */
    public Optional<Ownership> ownership(int shard) {
        Assignment assignment = current;
        if (assignment == null) {
            return Optional.empty();
        }
        int owner = assignment.owner(shard).orElse(-1);
        boolean mine = owner == self && Arrays.binarySearch(acting(assignment), shard) >= 0;
        return Optional.of(new Ownership(shard, owner, mine, assignment.epoch()));
    }

    public Optional<Ownership> ownership(String key) {
        return ownership(shardCount.shardOf(key));
    }

    /**
     * Whether this node owns a shard right now. For anything with a side effect, read {@link #ownership(int)}
     * instead, which carries the epoch to fence it with.
     */
    public boolean owns(int shard) {
        return ownership(shard).map(Ownership::isMine).orElse(false);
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

    /**
     * The shards this node may act on now: assigned to it, and with an acknowledged handover, under a live lease.
     */
    public int[] ownedShards() {
        Assignment assignment = current;
        return assignment == null ? new int[0] : acting(assignment);
    }

    /**
     * How long this node's lease has left, with an acknowledged handover: do not start an action that could outlast
     * it. Empty with a fenced handover, or while there is no lease.
     */
    public Optional<Duration> leaseRemaining() {
        Assignment assignment = current;
        if (handover != Handover.ACKNOWLEDGED || assignment == null || closed) {
            return Optional.empty();
        }
        long left = leaseExpiry(assignment) - loop.nowNanos();
        return left > 0 ? Optional.of(Duration.ofNanos(left)) : Optional.empty();
    }

    /**
     * Changes this node's weight and zone, and the leader replans with them; weight 0 drains the node through the
     * usual handover, without a restart. Callable from any thread.
     */
    public void declare(int weight, String zone) {
        Member next = Member.of(self, weight, zone);
        loop.execute(() -> {
            declared = next;
            if (leading) {
                attributes.put(self, next);
                assign("declared weight " + weight + " in zone " + zone);
            } else {
                announceDue = true;
                renewDue = true;
                pump();
            }
        });
    }

    /**
     * Confirms this node stopped working on a shard it was told to release, when built with
     * {@link ReleaseConfirmation#BY_APPLICATION}. Callable from any thread.
     */
    public void released(int shard) {
        shardCount.requireShard(shard);
        loop.execute(() -> confirm(shard));
    }

    // ------------------------------------------------------------------ the lease, on any thread

    /**
     * The shards this node may act on under an assignment. A leader that has caught up and planned holds a lease from
     * its quorum's last confirmation, because nobody can renew it for it. Any other node, a new leader still catching
     * up included, holds what its last renewal validated: the shards it owned in the epoch it renewed on, of which it
     * keeps those still assigned to it now. A shard it gains waits for the next renewal, so no node can act on a shard
     * by holding an assignment already outdated for it.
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
        if (leading && planning) {
            return assigned;
        }
        Grant held = grant;
        int[] validated = held == null ? new int[0] : held.shards;
        return Arrays.stream(assigned).filter(shard -> Arrays.binarySearch(validated, shard) >= 0).toArray();
    }

    private long leaseExpiry(Assignment assignment) {
        long lease = assignment.leaseMillis() * 1_000_000;
        if (leading && planning) {
            OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
            return confirmedAt.isPresent() ? confirmedAt.getAsLong() + lease : Long.MIN_VALUE;
        }
        Grant held = grant;
        return held == null ? Long.MIN_VALUE : held.expiresAt;
    }

    /**
     * A renewal the leader answered: a lease ending at {@code expiresAt} on this node's clock, over the shards,
     * ascending, the node owned in the epoch it renewed on.
     */
    private static final class Grant {
        final long expiresAt;
        final int[] shards;

        Grant(long expiresAt, int[] shards) {
            this.expiresAt = expiresAt;
            this.shards = shards;
        }
    }

    // ------------------------------------------------------------------ leadership

    private void onLeadership(Optional<Node> next, long term) {
        boolean selfLeads = next.map(Node::isSelf).orElse(false);
        // A node re-elected in a new term starts its bookkeeping afresh, so the same leader in a new term is a change.
        if (!next.equals(Optional.ofNullable(leader)) || selfLeads != leading || term != followedTerm) {
            followedTerm = term;
            // Only the leader of the term just before can be trusted gone: it cannot rejoin that term, while a node
            // that left earlier may have restarted under a leadership this node never heard of.
            OptionalInt previousLeaderLeft = leaderLeftInTerm == lastLeaderTerm && lastLeaderTerm + 1 == term
                    ? OptionalInt.of(lastLeader) : OptionalInt.empty();
            next.ifPresent(node -> {
                lastLeader = node.id();
                lastLeaderTerm = term;
            });
            leader = next.filter(node -> !node.isSelf()).orElse(null);
            session = 0;
            inFlight = false;
            // A confirmation belongs to the leadership that received it; the next one must hear it again, or a shard
            // it inherits as released waits for a confirmation already given.
            toConfirm.addAll(confirmed);
            if (selfLeads) {
                lead(term, previousLeaderLeft);
            }
        }
        if (!selfLeads && leading) {
            leading = false;
            planning = false;
            servedAssignment = null;
            leaderView = null;
            sessions.clear();
        }
        refresh();
        pump();
    }

    private void lead(long term, OptionalInt previousLeaderLeft) {
        leading = true;
        leadingTerm = term;
        attributes.clear();
        Assignment inForce = current;
        if (inForce != null) {
            inForce.members().forEach(member -> attributes.put(member.id(), member));
        }
        attributes.put(self, declared);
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
        toConfirm.clear();
        Assignment held = current;
        leaderView = held;
        if (held != null) {
            remember(held);
        }
        planning = false;
        log.info("node {} leads term {}; waiting for every member to renew, or {}ms, before planning", self, term,
                (long) (leaseMillis * (1 + leaseDrift)));
        loop.schedule(this::checkReady, (long) (leaseMillis * (1 + leaseDrift)) + 1);
        checkReady();
    }

    /**
     * A new leader plans only once it knows the newest assignment any live owner may act on: every member has renewed,
     * saying what it holds, or has run out its lease. Planning from an older one could hand a shard back to a node that
     * already released it.
     */
    private void checkReady() {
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
        Assignment view = leaderView;
        if (newest.isPresent() && (view == null || newest.get().getValue().isAfter(view.epoch()))) {
            adopt(newest.get().getKey(), newest.get().getValue());
            return;
        }
        planning = true;
        firstPlan = true;
        assign("leads term " + leadingTerm);
    }

    private void adopt(int holder, Epoch epoch) {
        Node from = coordinator.members().stream().filter(node -> node.id() == holder).findFirst().orElse(null);
        if (from == null || inFlightAdoption) {
            return;
        }
        inFlightAdoption = true;
        transport.request(from, authenticator.sign(Protocol.held(self))).whenComplete((signed, failure) -> loop.execute(() -> {
            inFlightAdoption = false;
            Assignment adopted = failure == null ? decodeAssignment(signed) : null;
            if (adopted != null && adopted.epoch().equals(epoch)) {
                remember(adopted);
                leaderView = adopted;
                log.info("node {} adopted {} from node {}, newer than what it held", self, epoch, holder);
                Assignment held = current;
                if (held == null || adopted.epoch().isAfter(held.epoch())) {
                    apply(adopted);
                }
            }
            loop.schedule(this::checkReady, adopted != null ? 0 : FIRST_RETRY_MILLIS);
        }));
    }

    /**
     * Places the shards over the members still present, stages the move with an acknowledged handover, and publishes
     * whatever changed. Only the leader assigns, and with an acknowledged handover only once it is ready.
     */
    private void assign(String why) {
        if (!leading || !planning) {
            return;
        }
        List<Member> members = coordinator.members().stream()
                .filter(node -> !gone.contains(node.id()))
                .map(node -> attributes.getOrDefault(node.id(), Member.of(node.id())))
                .sorted(Comparator.comparingInt(Member::id))
                .collect(Collectors.toList());
        Assignment base = handover == Handover.ACKNOWLEDGED ? leaderView : current;
        Assignment target = placement.place(Epoch.of(leadingTerm, 0), shardCount, members, Optional.ofNullable(base));
        Assignment next = target;
        long now = loop.nowNanos();
        if (handover == Handover.ACKNOWLEDGED && base != null) {
            next = HandoverPlan.stage(base, target, leases::isReleased, node -> node != self && confirmedSinceExpiry(node))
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
        if (epoch.get().term() != leadingTerm) {
            // The election moved on to a leadership this node has not been told of yet: what it planned belongs to the
            // old one, and the new one starts by catching up, once its event arrives.
            log.debug("node {} planned for term {} but the election is in term {}; not publishing", self, leadingTerm,
                    epoch.get().term());
            return;
        }
        wanted = null;
        firstPlan = false;
        Assignment published = next.stamped(epoch.get(), handover, leaseMillis, members);
        remember(published);
        leaderView = published;
        servedAssignment = authenticator.sign(Protocol.assignment(AssignmentCodec.encode(published)));
        for (int shard = 0; shard < shardCount.value(); shard++) {
            if (published.releasing(shard).isEmpty()) {
                leases.granted(shard);
            }
        }
        log.info("node {} {} and published {} over {} members", self, why, published, members.size());
        apply(published);
        scheduleReplan(published, now);
    }

    /**
     * A move waiting on an owner that neither confirms nor renews proceeds when that owner's lease runs out.
     */
    /**
     * A holder's shards may go elsewhere only once a quorum confirmed this leadership after its lease ran out: before,
     * a successor this node has not heard of may have extended that lease.
     */
    private boolean confirmedSinceExpiry(int node) {
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        return confirmedAt.isPresent() && confirmedAt.getAsLong() > leases.expiresAt(node);
    }

    private void scheduleReplan(Assignment view, long now) {
        if (handover != Handover.ACKNOWLEDGED) {
            return;
        }
        long soonest = Long.MAX_VALUE;
        for (int shard = 0; shard < shardCount.value(); shard++) {
            OptionalInt holder = view.releasing(shard);
            if (holder.isPresent() && holder.getAsInt() != self) {
                soonest = Math.min(soonest, leases.expiresAt(holder.getAsInt()));
            }
        }
        if (soonest != Long.MAX_VALUE && soonest < replanAt) {
            replanAt = soonest;
            loop.schedule(() -> {
                replanAt = Long.MAX_VALUE;
                assign("saw a lease run out");
            }, soonest > now ? (soonest - now) / 1_000_000 + 1 : CONFIRMATION_RETRY_MILLIS);
        }
    }

    private void remember(Assignment assignment) {
        known.put(assignment.epoch(), assignment);
        if (known.size() > HISTORY) {
            known.keySet().stream().sorted().limit(known.size() - HISTORY).collect(Collectors.toList()).forEach(known::remove);
        }
    }

    // ------------------------------------------------------------------ membership

    private void onDeparted(int node) {
        if (node == lastLeader) {
            leaderLeftInTerm = lastLeaderTerm;
        }
        silentSince.remove(node);
        leases.departed(node);
        if (gone.add(node)) {
            assign("saw node " + node + " leave");
            checkReady();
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
                checkReady();
            }
        }, silenceGrace.toMillis());
    }

    private void onReachable(int node) {
        silentSince.remove(node);
        if (gone.remove(node)) {
            assign("saw node " + node + " come back");
        }
    }

    // ------------------------------------------------------------------ following

    private void onPublished(Node from, Epoch epoch) {
        if (from.isSelf()) {
            return;
        }
        Assignment held = current;
        if ((held != null && !epoch.isAfter(held.epoch())) || (wanted != null && !epoch.isAfter(wanted))) {
            return;
        }
        wanted = epoch;
        attempts = 0;
        fetch(from, epoch);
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
        log.debug("fetching {} from node {} failed ({}); retrying in {}ms", target, from.id(), problem, delay);
        loop.schedule(() -> {
            if (target.equals(wanted)) {
                fetch(from, target);
            }
        }, delay);
    }

    private void apply(Assignment next) {
        current = next;
        renewDue = true;
        log.info("node {} applied {}: {} shards assigned to it", self, next.epoch(), next.ownedBy(self).length);
        refresh();
        pump();
    }

    /**
     * Tells the listener which shards this node gained and lost since it was last told, counting a shard as this
     * node's only while its lease is live; then queues the confirmation of every shard it is releasing.
     */
    private void refresh() {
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
        confirmed.removeIf(shard -> assignment.releasing(shard).orElse(-1) != self);
        toConfirm.removeIf(shard -> assignment.releasing(shard).orElse(-1) != self);
        if (!assignment.epoch().equals(confirmationsSentFor)) {
            // The leader forgets a release once it grants the shard, and a node that skipped a version granting it
            // back and releasing it again cannot tell; a confirmation stays true until it sees the grant, so resend.
            confirmationsSentFor = assignment.epoch();
            toConfirm.addAll(confirmed);
        }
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
        if (assignment == null || assignment.releasing(shard).orElse(-1) != self || !confirmed.add(shard)) {
            return;
        }
        if (leading) {
            leases.released(shard, self);
            loop.execute(() -> assign("released shard " + shard + " itself"));
        } else {
            toConfirm.add(shard);
            pump();
        }
    }

    // ------------------------------------------------------------------ talking to the leader, one request at a time

    private void tick() {
        renewDue = true;
        releaseDeferred = false;
        continueOwnLeaseWhileCatchingUp();
        refresh();
        pump();
        loop.schedule(this::tick, handover == Handover.ACKNOWLEDGED ? Math.max(1, leaseMillis / 3) : ANNOUNCE_RETRY_MILLIS);
    }

    /**
     * Sends the follower's next request, if none is in flight: a HELLO without a session; then, acknowledged, any
     * release waiting, otherwise a renewal; fenced, an announcement once per session and per declaration. Called on
     * every tick and whenever there may be something to send.
     */
    private void pump() {
        if (leading || leader == null || inFlight) {
            return;
        }
        boolean acknowledged = handover == Handover.ACKNOWLEDGED;
        boolean releasing = acknowledged && !toConfirm.isEmpty() && !releaseDeferred;
        boolean announcing = !acknowledged && announceDue;
        if (session != 0 && !releasing && !announcing && !(acknowledged && renewDue)) {
            return;
        }
        Node to = leader;
        long term = currentLeaderTerm;
        inFlight = true;
        if (session == 0) {
            long nonce = random.nextLong();
            send(to, Protocol.hello(self, nonce), answer -> {
                if (answer.kind() == Protocol.Kind.SESSION && answer.nonce() == nonce) {
                    session = answer.session();
                    sequence = 0;
                    renewDue = true;
                    announceDue = true;
                }
            });
            return;
        }
        long sentSession = session;
        long sentSequence = ++sequence;
        if (announcing) {
            Member announced = declared;
            send(to, Protocol.announce(self, sentSession, sentSequence, announced), answer -> {
                if (answer.kind() == Protocol.Kind.ANNOUNCED && echoes(answer, sentSession, sentSequence)
                        && announced.equals(declared)) {
                    announceDue = false;
                } else {
                    resetIfRefused(answer);
                }
            });
            return;
        }
        if (releasing) {
            int[] shards = toConfirm.stream().mapToInt(Integer::intValue).toArray();
            Epoch under = current.epoch();
            send(to, Protocol.release(self, sentSession, sentSequence, under, shards), answer -> {
                if (answer.kind() == Protocol.Kind.RELEASED && echoes(answer, sentSession, sentSequence)) {
                    for (int shard : shards) {
                        toConfirm.remove(shard);
                    }
                } else if (answer.kind() == Protocol.Kind.STALE && echoes(answer, sentSession, sentSequence)) {
                    releaseDeferred = true;
                } else {
                    resetIfRefused(answer);
                }
            });
            return;
        }
        renewDue = false;
        Assignment held = current;
        Epoch heldEpoch = held == null ? null : held.epoch();
        int[] claimed = held == null ? new int[0] : held.ownedBy(self);
        long sentAt = loop.nowNanos();
        long lease = (held == null ? leaseMillis : held.leaseMillis()) * 1_000_000;
        send(to, Protocol.renew(self, sentSession, sentSequence, heldEpoch, declared), answer -> {
            if (answer.kind() == Protocol.Kind.RENEWED && echoes(answer, sentSession, sentSequence)) {
                extend(new Grant(sentAt + lease - answer.confirmedAgoNanos(), claimed));
            } else if (answer.kind() == Protocol.Kind.PENDING && echoes(answer, sentSession, sentSequence)) {
                Grant unbroken = grant;
                if (unbroken != null && sentAt < unbroken.expiresAt) {
                    extend(new Grant(sentAt + lease - answer.confirmedAgoNanos(), unbroken.shards));
                }
            } else if (answer.kind() == Protocol.Kind.STALE && echoes(answer, sentSession, sentSequence)) {
                onPublished(to, Epoch.of(term, 1));
            } else {
                resetIfRefused(answer);
            }
        });
    }

    /**
     * A leader catching up cannot renew with itself, so it gives itself what it answers others: an unbroken lease
     * continues from its last quorum confirmation.
     */
    private void continueOwnLeaseWhileCatchingUp() {
        Grant unbroken = grant;
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        if (!leading || planning || unbroken == null || confirmedAt.isEmpty()
                || confirmedAt.getAsLong() >= unbroken.expiresAt) {
            return;
        }
        Assignment held = current;
        long lease = (held == null ? leaseMillis : held.leaseMillis()) * 1_000_000;
        extend(new Grant(confirmedAt.getAsLong() + lease, unbroken.shards));
    }

    private void extend(Grant next) {
        grant = next;
        loop.schedule(this::refresh, Math.max(0, next.expiresAt - loop.nowNanos()) / 1_000_000 + 1);
    }

    private void send(Node to, byte[] request, java.util.function.Consumer<Protocol.Answer> onAnswer) {
        transport.request(to, authenticator.sign(request)).whenComplete((signed, failure) -> loop.execute(() -> {
            inFlight = false;
            if (failure == null && to.equals(leader)) {
                try {
                    onAnswer.accept(Protocol.readAnswer(authenticator.verify(signed)));
                } catch (IllegalArgumentException bad) {
                    log.debug("a bad answer from node {}: {}", to.id(), bad.getMessage());
                }
            }
            refresh();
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

    // ------------------------------------------------------------------ answering, on the transport's threads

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
        int node = request.sender();
        if (gone.contains(node) || !sessions.accept(node, request.session(), request.sequence())) {
            return Protocol.bare(Protocol.Kind.REFUSED);
        }
        heard(request.declared());
        leases.renewed(node, loop.nowNanos(), request.epoch());
        loop.execute(() -> {
            checkReady();
            assign("heard node " + node + " renew");
        });
        OptionalLong confirmedAt = coordinator.leadershipConfirmedNanos();
        if (confirmedAt.isEmpty()) {
            return Protocol.echo(Protocol.Kind.STALE, request.session(), request.sequence());
        }
        long confirmedAgo = Math.max(0, loop.nowNanos() - confirmedAt.getAsLong());
        if (request.epoch() == null || (planning && claimsStillHold(node, request.epoch()))) {
            return Protocol.lease(Protocol.Kind.RENEWED, request.session(), request.sequence(), confirmedAgo);
        }
        if (!planning) {
            return Protocol.lease(Protocol.Kind.PENDING, request.session(), request.sequence(), confirmedAgo);
        }
        return Protocol.echo(Protocol.Kind.STALE, request.session(), request.sequence());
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

    private boolean claimsStillHold(int node, Epoch heldEpoch) {
        Assignment held = known.get(heldEpoch);
        Assignment view = leaderView;
        if (held == null || view == null) {
            return false;
        }
        for (int shard : held.ownedBy(node)) {
            if (view.owner(shard).orElse(-1) != node && view.releasing(shard).orElse(-1) != node) {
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
        int node = request.sender();
        if (!sessions.accept(node, request.session(), request.sequence())) {
            return Protocol.bare(Protocol.Kind.REFUSED);
        }
        if (!planning) {
            return Protocol.echo(Protocol.Kind.STALE, request.session(), request.sequence());
        }
        Assignment view = leaderView;
        for (int shard : request.shards()) {
            if (view != null && shard < shardCount.value() && view.releasing(shard).orElse(-1) == node) {
                leases.released(shard, node);
            }
        }
        loop.execute(() -> assign("heard node " + node + " release"));
        return Protocol.echo(Protocol.Kind.RELEASED, request.session(), request.sequence());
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
     * Hands every event to the shardos thread, so the coordinator's own thread is never held.
     */
    private final class Events implements CoordinatorListener {

        @Override
        public void onLeadership(Optional<Node> leader, long term) {
            loop.execute(() -> {
                // A leadership reported out of order, after a newer one, is history: acting on it would chase a node
                // that no longer leads.
                if (term < currentLeaderTerm) {
                    return;
                }
                currentLeaderTerm = term;
                Shardos.this.onLeadership(leader, term);
            });
        }

        @Override
        public void onPublished(Node leader, Epoch epoch) {
            loop.execute(() -> Shardos.this.onPublished(leader, epoch));
        }

        @Override
        public void onDeparted(int nodeId) {
            loop.execute(() -> Shardos.this.onDeparted(nodeId));
        }

        @Override
        public void onUnreachable(int nodeId) {
            loop.execute(() -> Shardos.this.onUnreachable(nodeId));
        }

        @Override
        public void onReachable(int nodeId) {
            loop.execute(() -> Shardos.this.onReachable(nodeId));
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
        private double leaseDrift = 0.01;
        private ReleaseConfirmation releaseConfirmation = ReleaseConfirmation.AUTOMATIC;
        private int weight = 1;
        private String zone = Member.DEFAULT_ZONE;
        private Loop loop;
        private Random random;

        private Builder() {
        }

        /**
         * This node's share of shards and where it runs, weight 1 in {@link Member#DEFAULT_ZONE} by default; sent to
         * the leader, and changeable later with {@link Shardos#declare(int, String)}.
         */
        public Builder declare(int weight, String zone) {
            Member.of(0, weight, zone);
            this.weight = weight;
            this.zone = zone;
            return this;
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
         * How much faster one node's clock may run than another's over a lease, 1% by default. The leader waits this
         * much longer than the lease before granting a lapsed owner's shards. Not a correction for clocks that disagree
         * on the time, which shardos never compares.
         */
        public Builder leaseDrift(double leaseDrift) {
            if (leaseDrift < 0 || leaseDrift > 1) {
                throw new IllegalArgumentException("leaseDrift must be 0 to 1, but was " + leaseDrift);
            }
            this.leaseDrift = leaseDrift;
            return this;
        }

        /**
         * Who confirms that a node stopped working on a shard it releases, {@link ReleaseConfirmation#AUTOMATIC} by
         * default. Only an {@link Handover#ACKNOWLEDGED} handover asks.
         */
        public Builder releaseConfirmation(ReleaseConfirmation releaseConfirmation) {
            this.releaseConfirmation = Objects.requireNonNull(releaseConfirmation, "releaseConfirmation");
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
