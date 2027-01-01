package io.fginc.legio.internal.cluster;

import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.ClusterMessages.IndirectAck;
import io.fginc.legio.internal.cluster.ClusterMessages.Ping;
import io.fginc.legio.internal.cluster.ClusterMessages.PingAck;
import io.fginc.legio.internal.cluster.ClusterMessages.PingReq;
import io.fginc.legio.internal.cluster.ClusterMessages.Sync;
import io.fginc.legio.internal.cluster.ClusterMessages.SyncResponse;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.ConnectionRefusedException;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.HandshakeException;
import io.fginc.legio.internal.net.HandshakeException.Reason;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Discovery;
import io.fginc.legio.spi.Message;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;
import java.util.stream.Collectors;

/**
 * Membership by gossip (SWIM). No member is special: each node keeps its own member list, probes one
 * member per period and spreads what it learns on the probe messages themselves.
 *
 * <ul>
 *   <li><b>Probe.</b> At each {@link #probe()} (every {@code probeInterval}), the verdict on the
 *       previous probe falls, then a new target is pinged, in a shuffled round-robin over the
 *       members. Without an answer within {@code probeTimeout}, {@code indirectProbes} other members
 *       ping it on this node's behalf. If nobody got an answer by the next period, the target
 *       becomes {@link MemberState#SUSPECT}.</li>
 *   <li><b>Suspicion.</b> A suspect that hears of it takes a higher incarnation, which clears it.
 *       A suspicion that lasts {@code suspicionTimeout} on a node makes that node declare the member
 *       {@link MemberState#DEAD}.</li>
 *   <li><b>Refused connection.</b> When a request to a member breaks, or another member suspects it,
 *       this node pings it at once, out of turn. If its host refuses the connection, the process is
 *       gone: it is suspected, other members try too, and a second refusal {@code probeTimeout}
 *       later makes it {@link MemberState#DEAD} without the suspicion timeout. A member that is
 *       paused, or cut off by the network, does not refuse: it keeps the whole timeout. Refusals
 *       alone do not condemn a member that speaks: the verdict waits until the member has been
 *       silent for a {@code probeInterval} and a tenth of {@code probeTimeout}, and a process that
 *       sent a message after refusing this node (a firewall that rejects one way) only gets the
 *       suspicion timeout, until it answers a ping again. A message that comes within a tenth of
 *       {@code probeTimeout} of the first refusal does not count: a process that dies may have sent
 *       it before.</li>
 *   <li><b>Dissemination.</b> Each change rides on the next pings and acks, about 4·⌈log₂(n+1)⌉
 *       times, which reaches every member in O(log n) periods with high probability.</li>
 *   <li><b>Push-pull.</b> {@link Sync} exchanges whole member lists: to join (any member answers, no
 *       admission), at every {@link #sync()} with a random member, and with a discovery address that
 *       no counted member has. The last one finds the members lost during a network cut: both sides
 *       learn each other back, each refutes the death notice the other side holds about it, and the
 *       data layer reconciles the copies when the view grows.</li>
 *   <li><b>Leave.</b> Listeners hand the data over first ({@link MembershipListener#leaving}), then
 *       {@link MemberState#LEFT} is sent to every member.</li>
 * </ul>
 *
 * <p>The {@link ClusterView} counts {@link MemberState#ALIVE} and {@link MemberState#SUSPECT}
 * members: a suspicion is not a failure, and a process paused by its garbage collector keeps its
 * partitions; operations aimed at a member that is really down fail and retry until it is declared
 * dead.
 *
 * <p>Time, randomness and scheduling are injected: the clock, the random generator and the
 * {@link Scheduler} that runs {@link #probe()} every {@code probeInterval} and {@link #sync()} every
 * {@code syncInterval} once joined. Nothing waits but {@link #leave()}, through the scheduler:
 * answers are handled in the messenger's callbacks, so the protocol runs unchanged on a simulated
 * scheduler.
 */
public final class SwimMembership implements Membership {

    private static final System.Logger LOG = System.getLogger(SwimMembership.class.getName());

    /** λ of SWIM: each change is piggybacked λ·⌈log₂(n+1)⌉ times. */
    private static final int RETRANSMIT_MULTIPLIER = 4;
    /** Most changes piggybacked on one message. */
    private static final int MAX_PIGGYBACK = 16;
    /** Dead and left members are remembered for this many suspicion timeouts, then forgotten. */
    private static final int TOMBSTONE_SUSPICION_TIMEOUTS = 10;

    /** The probe of the current period; {@code number} matches the indirect acks to it. */
    private record Probe(Member target, long number) {}

    /** Pings of one {@link Check}, the confirmation included, when the link keeps breaking. */
    private static final int CHECK_ATTEMPTS = 4;

    /**
     * A member pinged out of turn, see {@link #check}; {@code number} matches the indirect acks to it.
     * Guarded by lock.
     */
    private static final class Check {
        final Member target;
        final long number;
        final long since;
        /** The suspicion the last refusal raised; null before the first one. */
        MemberRecord suspicion;
        /** Since the first refusal, the member spoke or another member reached it. */
        boolean reached;

        boolean over;

        Check(Member target, long number, long since) {
            this.target = target;
            this.number = number;
            this.since = since;
        }
    }

    private final LegioConfig config;
    private final Member self;
    private final Clock clock;
    private final Scheduler scheduler;
    private final RandomGenerator random;
    private final Messenger messenger;
    private final Discovery discovery;
    private final List<MembershipListener> listeners = new CopyOnWriteArrayList<>();

    /**
     * What this node saw first-hand of one member, for the verdict on refused connections. Guarded by
     * lock; forgotten with the member's record.
     */
    private static final class Contact {
        /** Clock time of the last message it sent this node itself (ping, indirect ping, sync). */
        long heard = Long.MIN_VALUE;
        /** Generation of its process that last refused a connection from this node. */
        long refused = Long.MIN_VALUE;
        /** Clock time of the first refusal of that generation. */
        long refusedAt;
        /**
         * Generation of its process that spoke after refusing: its refusals say nothing about its
         * death, only the suspicion timeout does. Cleared when it answers a ping of this node.
         */
        long oneWay = Long.MIN_VALUE;
    }

    private final Object lock = new Object();
    // Guarded by lock.
    private final Map<String, Contact> contacts = new HashMap<>();
    // Guarded by lock.
    private final MemberTable table;
    private final Dissemination dissemination = new Dissemination(RETRANSMIT_MULTIPLIER);
    private final List<String> probeOrder = new ArrayList<>();
    private int probeIndex;
    private Probe probe;
    private boolean probeAcked;
    private long probeCount;
    /** The last check of each member, by uuid; forgotten a probe interval after it started, once over. */
    private final Map<String, Check> checks = new HashMap<>();

    private boolean leaving;
    private List<Scheduler.Cancellable> timers = List.of();

    /** Addresses whose broken link is about to be looked at: a burst of failures starts one check. */
    private final Set<Address> broken = ConcurrentHashMap.newKeySet();

    private volatile ClusterView view = ClusterView.EMPTY;
    // Separate from the published view. Close admission before the first preflight RPC.
    private volatile boolean maintenanceRequested;

    public void maintenanceRequested(boolean requested) {
        maintenanceRequested = requested;
    }

    @Override
    public boolean inMaintenance() {
        return maintenanceRequested || Membership.super.inMaintenance();
    }

    private volatile boolean joined;
    private volatile boolean running;

    /**
     * @param clock     reads the time of {@code scheduler}
     * @param scheduler runs the probe and sync periods, and the waits of {@link #leave()}
     * @param random    draws probe targets and indirect probers; only used under the membership's
     *                  lock, so it need not be thread-safe. Seed it to replay a run.
     * @param generation this process of the member: its start time, higher at each restart of a
     *                   member that keeps its uuid (see {@link MemberRecord#generation()})
     */
    public SwimMembership(
            LegioConfig config,
            Member self,
            long generation,
            Clock clock,
            Scheduler scheduler,
            RandomGenerator random,
            Messenger messenger,
            Discovery discovery) {
        this.config = config;
        this.self = self;
        this.clock = clock;
        this.scheduler = scheduler;
        this.random = random;
        this.messenger = messenger;
        this.discovery = discovery;
        this.table = new MemberTable(self, generation, clock.nanos());
        if (config.topology().declared()) {
            publish(TopologyAttribute.KEY, TopologyAttribute.encode(config.topology()));
        }
    }

    /** Registers the protocol's messages and handlers. Call before the messenger starts. */
    public void registerHandlers() {
        messenger.register(PingAck.TYPE);
        messenger.register(SyncResponse.TYPE);
        messenger.register(Ping.TYPE, this::handlePing);
        messenger.register(PingReq.TYPE, this::handlePingReq);
        messenger.register(IndirectAck.TYPE, this::handleIndirectAck);
        messenger.register(Sync.TYPE, this::handleSync);
        messenger.onLinkFailure(this::linkBroken);
    }

    @Override
    public Member self() {
        return self;
    }

    @Override
    public ClusterView view() {
        return view;
    }

    @Override
    public boolean joined() {
        return joined;
    }

    @Override
    public void addListener(MembershipListener listener) {
        listeners.add(listener);
    }

    /** Snapshot of one member, including a tombstone if it is still known. */
    public Optional<MemberRecord> recordOf(String uuid) {
        synchronized (lock) {
            return table.get(uuid);
        }
    }

    @Override
    public long generation(String uuid) {
        return recordOf(uuid).map(MemberRecord::generation).orElse(Long.MIN_VALUE);
    }

    @Override
    public List<MemberRecord> records() {
        synchronized (lock) {
            return table.all();
        }
    }

    @Override
    public Map<String, String> attributes() {
        synchronized (lock) {
            return TopologyAttribute.visible(table.self().attributes());
        }
    }

    private static final String POLICY = MemberRecord.POLICY;
    private volatile ClusterState policy = ClusterState.ACTIVE;
    private long revision;
    /**
     * The member, as {@code uuid/generation}, on whose behalf the cluster is {@link
     * ClusterState#PASSIVE} ({@link #holdPassive}); {@code null} when the state is not held.
     */
    private String holder;
    /** The state the cluster goes back to once {@link #holder} is gone. */
    private ClusterState resume;

    @Override
    public ClusterState clusterState() {
        return policy;
    }

    @Override
    public void setClusterState(ClusterState state) {
        synchronized (lock) {
            adopt(Math.incrementExact(revision), java.util.Objects.requireNonNull(state), null, null);
        }
    }

    @Override
    public void holdPassive() {
        synchronized (lock) {
            MemberRecord self = table.self();
            ClusterState back = holder == null ? policy : resume;
            adopt(Math.incrementExact(revision), ClusterState.PASSIVE, self.uuid() + "/" + self.generation(), back);
        }
    }

    @Override
    public boolean holdsPassive() {
        synchronized (lock) {
            MemberRecord self = table.self();
            return policy == ClusterState.PASSIVE && (self.uuid() + "/" + self.generation()).equals(holder);
        }
    }

    @Override
    public boolean passiveHeld() {
        synchronized (lock) {
            return holder != null;
        }
    }

    @Override
    public boolean clusterStateAdopted() {
        synchronized (lock) {
            String current = encodePolicy();
            for (MemberRecord record : table.all()) {
                if (!record.state().counted() || record.member().lite()) continue;
                String value = record.attributes().get(POLICY);
                if (revision == 0 && value == null) continue; // never changed: ACTIVE everywhere
                if (!current.equals(value) && published(value) <= revision) return false;
            }
            return true;
        }
    }

    /** The published form of the policy: {@code revision:STATE}, or {@code revision:PASSIVE:holder:RESUME}. Caller holds lock. */
    private String encodePolicy() {
        return revision + ":" + policy.name() + (holder == null ? "" : ":" + holder + ":" + resume.name());
    }

    /** The revision of a published policy; 0 when there is none or it cannot be read. */
    private static long published(String value) {
        if (value == null) return 0;
        int split = value.indexOf(':');
        try {
            return split < 1 ? 0 : Long.parseLong(value.substring(0, split));
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /**
     * Relay the winning record from every observer, including after its publisher leaves; at the same
     * revision the higher state wins, then the higher holder, so that every member keeps the same one.
     * Caller holds lock.
     */
    private void adopt(long version, ClusterState state, String heldBy, ClusterState back) {
        if (version < revision) return;
        if (version == revision) {
            int order = state.compareTo(policy);
            if (order < 0 || (order == 0 && compareHolders(heldBy, holder) <= 0)) return;
        }
        revision = version;
        policy = state;
        holder = state == ClusterState.PASSIVE ? heldBy : null;
        resume = holder == null ? null : back;
        publish(POLICY, encodePolicy());
        listeners.forEach(l -> l.policyChanged(state));
        releaseIfHolderGone();
    }

    private static int compareHolders(String a, String b) {
        if (a == null || b == null) return a == null ? (b == null ? 0 : -1) : 1;
        return a.compareTo(b);
    }

    /**
     * Gives the cluster its state back once the member holding it {@link ClusterState#PASSIVE} is
     * dead, has left or runs a later process: its backup will never end. Every member that sees it
     * does the same, at the same revision. Caller holds lock.
     */
    private void releaseIfHolderGone() {
        if (holder == null) return;
        int split = holder.lastIndexOf('/');
        String uuid = holder.substring(0, split);
        long generation;
        try {
            generation = Long.parseLong(holder.substring(split + 1));
        } catch (NumberFormatException e) {
            return;
        }
        Optional<MemberRecord> record = table.get(uuid);
        if (record.isEmpty()) return; // not known here yet: another member sees it
        MemberRecord r = record.get();
        if (r.state().counted() && r.generation() == generation) return;
        LOG.log(
                System.Logger.Level.WARNING,
                () -> r.member() + " is gone while it held the cluster PASSIVE for a backup: back to " + resume);
        adopt(Math.incrementExact(revision), resume, null, null);
    }

    private void observePolicy(MemberRecord record) {
        String value = record.attributes().get(POLICY);
        if (value == null) return;
        String[] parts = value.split(":", -1);
        if (parts.length != 2 && parts.length != 4) return;
        long version;
        ClusterState state;
        String heldBy = null;
        ClusterState back = null;
        try {
            version = Long.parseLong(parts[0]);
            state = ClusterState.valueOf(parts[1]);
            if (parts.length == 4) {
                heldBy = parts[2];
                back = ClusterState.valueOf(parts[3]);
                if (state != ClusterState.PASSIVE || heldBy.lastIndexOf('/') < 1) return;
            }
        } catch (IllegalArgumentException unknown) {
            return;
        }
        if (version > 0 && version < Long.MAX_VALUE) adopt(version, state, heldBy, back);
    }

    @Override
    public void setAttribute(String key, String value) {
        if (POLICY.equals(key)
                || TopologyAttribute.KEY.equals(key)
                || PersistenceAttribute.reserved(key)
                || MemberRecord.SERVICES.equals(key)
                || MemberRecord.MAINTENANCE.equals(key)
                || CpAttribute.KEY.equals(key)
                || Majority.KEY.equals(key)
                || EntryAttribute.KEY.equals(key)) {
            throw new IllegalArgumentException("Reserved cluster attribute: " + key);
        }
        publish(key, value);
    }

    @Override
    public void setCpAttribute(CpAttribute value) {
        publish(CpAttribute.KEY, value == null ? null : value.encode());
    }

    @Override
    public void setPersistenceAttribute(String key, String value) {
        if (!PersistenceAttribute.reserved(key)) {
            throw new IllegalArgumentException("Not a persistence attribute: " + key);
        }
        publishUnchecked(key, value); // may be longer than an application's: Loss bounds it
    }

    /** Publishes the reference of {@link Majority}. Must not be called from a {@link MembershipListener}. */
    void setReference(String value) {
        publishUnchecked(Majority.KEY, value);
    }

    /** Publish the services ready on this process without changing placement. */
    public void services(String value) {
        publish(MemberRecord.SERVICES, value);
    }

    /** Change placement with the same view notification on the publisher as on its peers. */
    public void maintenance(String report) {
        synchronized (lock) {
            publish(MemberRecord.MAINTENANCE, report);
            updateView();
        }
    }

    private void publish(String key, String value) {
        MemberRecord.checkAttribute(key, value);
        publishUnchecked(key, value);
    }

    private void publishUnchecked(String key, String value) {
        synchronized (lock) {
            Map<String, String> attributes = new TreeMap<>(table.self().attributes());
            if (value == null) {
                attributes.remove(key);
            } else {
                attributes.put(key, value);
            }
            if (attributes.size() > MemberRecord.allowed(attributes)) {
                throw new IllegalArgumentException("A member publishes at most " + MemberRecord.MAX_ATTRIBUTES
                        + " attributes, its topology included");
            }
            table.publish(attributes, clock.nanos()).ifPresent(record -> {
                dissemination.add(record);
                listeners.forEach(l -> l.memberChanged(record));
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Published attributes " + record.attributes().size() + ", incarnation "
                                + record.incarnation());
            });
        }
    }

    // --- joining ------------------------------------------------------------------------------

    /**
     * Exchanges member lists with every discovery address. Completes, with the first view, as soon as
     * one answers, or once all failed: this node then forms a cluster alone, and {@link #sync()}
     * keeps looking for the others. Then starts the probe and sync periods. Discovery may block
     * briefly in the calling task.
     *
     * <p>Completes with a {@link HandshakeException}, without joining, when an address runs another
     * version of Legio ({@link Reason#VERSION}): the cluster to join is that one, and a member alone
     * beside it would serve other data. Once joined, such an address is only left out.
     */
    public CompletableFuture<Void> start() {
        running = true;
        Address own = self.address();
        List<Address> candidates = discovery.candidates().stream()
                .filter(a -> !a.equals(own))
                .distinct()
                .toList();
        CompletableFuture<Void> round = new CompletableFuture<>();
        AtomicInteger unanswered = new AtomicInteger(candidates.size());
        if (candidates.isEmpty()) {
            round.complete(null);
        }
        for (Address candidate : candidates) {
            pushPull(candidate).whenComplete((accepted, refused) -> {
                if (refused != null) {
                    round.completeExceptionally(refused instanceof CompletionException c ? c.getCause() : refused);
                } else if (accepted || unanswered.decrementAndGet() == 0) {
                    round.complete(null);
                }
            });
        }
        return round.thenRun(this::completeJoin);
    }

    private void completeJoin() {
        synchronized (lock) {
            if (joined || !running) {
                return;
            }
            ClusterView first = table.view();
            view = first;
            joined = true;
            timers = List.of(
                    scheduler.repeat(config.probeInterval(), guarded("probe", this::probe)),
                    scheduler.repeat(config.syncInterval(), guarded("sync", this::sync)));
            ClusterView before = first.without(self.uuid());
            listeners.forEach(l -> l.viewChanged(before, first));
            MemberRecord entry = before.members().stream()
                    .findFirst()
                    .flatMap(m -> table.get(m.uuid()))
                    .orElseGet(table::self);
            publishUnchecked(EntryAttribute.KEY, EntryAttribute.process(entry));
            if (before.members().isEmpty()) {
                LOG.log(
                        System.Logger.Level.INFO,
                        "No other member of cluster '" + config.clusterName() + "' answered: started alone as " + self);
            } else {
                LOG.log(
                        System.Logger.Level.INFO,
                        () -> "Joined cluster '" + config.clusterName() + "': " + describe(first));
            }
        }
    }

    /**
     * Sends this node's member list to {@code to} and merges the answer; completes with "accepted", or
     * with the {@link HandshakeException} of a member of another version.
     */
    private CompletableFuture<Boolean> pushPull(Address to) {
        Sync request;
        synchronized (lock) {
            request = new Sync(config.clusterName(), table.self(), table.all());
        }
        return messenger.request(to, request).handle((response, error) -> {
            if (response instanceof SyncResponse sync && sync.accepted()) {
                synchronized (lock) {
                    mergeLocked(sync.from(), sync.records());
                    MemberRecord peer = sync.from();
                    if (peer.state() == MemberState.ALIVE
                            && !peer.uuid().equals(self.uuid())
                            && table.get(peer.uuid()).filter(peer::equals).isPresent()) {
                        listeners.forEach(l -> l.syncConfirmed(peer));
                    }
                }
                return true;
            }
            if (response instanceof SyncResponse) {
                LOG.log(System.Logger.Level.DEBUG, () -> to + " belongs to another cluster name; ignored");
            }
            Throwable cause = error instanceof CompletionException c ? c.getCause() : error;
            if (cause instanceof HandshakeException refused && refused.reason() == Reason.VERSION) {
                throw new CompletionException(refused);
            }
            return false;
        });
    }

    private Message handleSync(Sync sync) {
        synchronized (lock) {
            if (!sync.clusterName().equals(config.clusterName())) {
                return new SyncResponse(false, table.self(), List.of());
            }
            mergeLocked(sync.from(), sync.records());
            return new SyncResponse(true, table.self(), table.all());
        }
    }

    // --- probing ------------------------------------------------------------------------------

    /** One direct diagnostic ping. Do not involve helpers or change the current SWIM probe. */
    public CompletableFuture<Void> probeDirect(Member target) {
        Ping ping;
        synchronized (lock) {
            if (!running || !joined) {
                return CompletableFuture.failedFuture(new IllegalStateException("Not joined"));
            }
            MemberRecord known = table.get(target.uuid()).orElse(null);
            if (self.uuid().equals(target.uuid())
                    || known == null
                    || !known.state().counted()
                    || !known.member().equals(target)) {
                return CompletableFuture.failedFuture(new IllegalArgumentException("Expected a current remote member"));
            }
            ping = new Ping(table.self(), target.uuid(), List.of());
        }
        return messenger.request(target.address(), ping, config.probeTimeout()).thenAccept(reply -> {
            if (!(reply instanceof PingAck)) {
                throw new LegioException("No direct acknowledgement from " + target.uuid());
            }
        });
    }

    /**
     * One protocol period, run every {@code probeInterval}: concludes the previous probe,
     * declares expired suspects dead, forgets old tombstones, and pings the next member.
     */
    void probe() {
        Probe current;
        Ping ping;
        synchronized (lock) {
            if (!running || !joined) {
                return;
            }
            long now = clock.nanos();
            concludeProbe(now);
            for (MemberRecord suspect :
                    table.suspectsOlderThan(now, config.suspicionTimeout().toNanos())) {
                changed(table.put(suspect.with(MemberState.DEAD), now));
            }
            checks.values().removeIf(c -> c.over && !recent(c, now));
            table.purge(now, config.suspicionTimeout().toNanos() * TOMBSTONE_SUSPICION_TIMEOUTS);
            contacts.keySet().removeIf(uuid -> table.get(uuid).isEmpty());
            updateView();
            Member target = nextTarget();
            if (target == null) {
                probe = null;
                return;
            }
            current = new Probe(target, ++probeCount);
            probe = current;
            probeAcked = false;
            ping = new Ping(table.self(), target.uuid(), gossipFor(target));
        }
        messenger
                .request(current.target().address(), ping, config.probeTimeout())
                .whenComplete((response, error) -> onProbeAnswer(current, response));
    }

    /** Caller holds the lock. A probe nobody answered turns its alive target into a suspect. */
    private void concludeProbe(long now) {
        if (probe == null || probeAcked) {
            return;
        }
        table.get(probe.target().uuid())
                .filter(r -> r.state() == MemberState.ALIVE)
                .ifPresent(r -> changed(table.put(r.with(MemberState.SUSPECT), now)));
    }

    private void onProbeAnswer(Probe asked, Message response) {
        List<Member> helpers;
        PingReq request;
        synchronized (lock) {
            if (response instanceof PingAck ack) {
                answered(asked.target());
                mergeLocked(ack.gossip());
                if (probe == asked) {
                    probeAcked = true;
                }
                return;
            }
            if (probe != asked || probeAcked || !running) {
                return;
            }
            List<Member> candidates = table.others(MemberState.ALIVE).stream()
                    .map(MemberRecord::member)
                    .filter(m -> !m.uuid().equals(asked.target().uuid()))
                    .collect(Collectors.toCollection(ArrayList::new));
            helpers = pick(candidates, config.indirectProbes());
            if (helpers.isEmpty()) {
                return;
            }
            request = new PingReq(
                    table.self(), asked.target(), asked.number(), dissemination.take(MAX_PIGGYBACK, table.counted()));
        }
        LOG.log(
                System.Logger.Level.DEBUG,
                () -> asked.target() + " did not answer a ping; asking " + helpers.size() + " members");
        for (Member helper : helpers) {
            messenger.request(helper.address(), request).thenAccept(this::mergeAck);
        }
    }

    // --- checking a member whose process may be gone --------------------------------------------

    /** A request to {@code peer} broke. Takes no lock: the caller may hold any. */
    private void linkBroken(Address peer) {
        if (!running || !joined || !broken.add(peer)) {
            return;
        }
        scheduler.execute("check-" + peer, () -> {
            broken.remove(peer);
            String uuid;
            synchronized (lock) {
                uuid = table.all().stream()
                        .filter(r -> r.state().counted() && r.member().address().equals(peer))
                        .map(MemberRecord::uuid)
                        .findFirst()
                        .orElse(null);
            }
            if (uuid != null) {
                check(uuid);
            }
        });
    }

    private boolean recent(Check check, long now) {
        return now - check.since < config.probeInterval().toNanos();
    }

    /**
     * How long a member that refuses connections must have sent nothing before it is declared dead:
     * one probe interval, the longest a member alone with this node waits between two pings, plus
     * the retry gap of a check (a tenth of the probe timeout) for the jitter of that ping.
     */
    private long silenceBeforeVerdict() {
        return config.probeInterval().plus(retryGap()).toNanos();
    }

    /** Between two pings of a check whose link breaks; also the time that a message in flight may take. */
    private Duration retryGap() {
        return config.probeTimeout().dividedBy(10);
    }

    /** Pings a counted member at once, unless it was checked less than a probe interval ago. */
    private void check(String uuid) {
        Check check;
        synchronized (lock) {
            MemberRecord target = table.get(uuid).orElse(null);
            if (!running || !joined || target == null || !target.state().counted() || uuid.equals(self.uuid())) {
                return;
            }
            long now = clock.nanos();
            Check last = checks.get(uuid);
            if (last != null && (!last.over || recent(last, now))) {
                return;
            }
            check = new Check(target.member(), ++probeCount, now);
            checks.put(uuid, check);
        }
        ping(check, 1);
    }

    private void ping(Check check, int attempt) {
        Member target = check.target;
        Ping ping;
        synchronized (lock) {
            if (!running) {
                return;
            }
            ping = new Ping(table.self(), target.uuid(), gossipFor(target));
        }
        messenger
                .request(target.address(), ping, config.probeTimeout())
                .whenComplete((response, error) -> onCheckAnswer(check, attempt, response, error));
    }

    private void onCheckAnswer(Check check, int attempt, Message response, Throwable error) {
        Throwable cause = error instanceof CompletionException c && c.getCause() != null ? c.getCause() : error;
        if (cause instanceof ConnectionRefusedException) {
            onRefusal(check, attempt);
            return;
        }
        if (cause != null && !(cause instanceof TimeoutException) && attempt < CHECK_ATTEMPTS) {
            // A process that dies closes its links and its port one after the other: try again shortly.
            scheduler.schedule(retryGap(), () -> ping(check, attempt + 1));
            return;
        }
        synchronized (lock) {
            check.over = true;
            if (response instanceof PingAck ack) {
                answered(check.target);
                mergeLocked(ack.gossip());
            }
        }
    }

    /** Caller holds the lock. {@code target} took a connection from this node: its refusals are over. */
    private void answered(Member target) {
        Contact contact = contacts.get(target.uuid());
        if (contact != null) {
            contact.refused = Long.MIN_VALUE;
            contact.oneWay = Long.MIN_VALUE;
        }
    }

    /**
     * The first refusal makes the member a suspect, so that it can refute, and asks other members to
     * try; the second one, {@code probeTimeout} later, is the verdict unless anything showed it alive.
     * A record newer than the suspicion takes one more round: it may be a refutation, or older news.
     *
     * <p>The verdict needs the member silent for {@link #silenceBeforeVerdict}: one that sent a
     * message less than that ago is pinged again once that much has passed, and a message in between
     * leaves it to the suspicion timeout. A process that has spoken after refusing this node is never
     * condemned on refusals: it may only be unreachable one way. A message that arrives within a
     * {@link #retryGap} of the first refusal was perhaps in flight when the process died: it only
     * starts the silence again.
     */
    private void onRefusal(Check check, int attempt) {
        Member target = check.target;
        List<Member> helpers;
        PingReq request;
        synchronized (lock) {
            MemberRecord known = table.get(target.uuid()).orElse(null);
            // A member that restarted at another address: the old one says nothing about it.
            boolean moved = known != null && !known.member().address().equals(target.address());
            if (!running || known == null || !known.state().counted() || moved) {
                check.over = true;
                return;
            }
            long now = clock.nanos();
            Contact contact = contacts.computeIfAbsent(target.uuid(), uuid -> new Contact());
            if (contact.refused != known.generation()) {
                contact.refused = known.generation();
                contact.refusedAt = now;
            }
            boolean confirmed = known.equals(check.suspicion);
            boolean oneWay = contact.oneWay == known.generation();
            if (confirmed && !check.reached && !oneWay && contact.heard != Long.MIN_VALUE) {
                long wait = silenceBeforeVerdict() - (now - contact.heard);
                if (wait > 0) {
                    // Not an attempt: a message before the next ping ends the check (reached).
                    scheduler.schedule(Duration.ofNanos(wait), () -> ping(check, attempt));
                    return;
                }
            }
            if (check.reached || confirmed || attempt >= CHECK_ATTEMPTS) {
                check.over = true;
                if (confirmed && !check.reached && !oneWay) {
                    changed(table.put(known.with(MemberState.DEAD), now));
                    updateView();
                }
                return;
            }
            // First refusal, or a newer record came since: the last news of a dead member still travel.
            check.suspicion = known.with(MemberState.SUSPECT);
            if (known.state() == MemberState.ALIVE) {
                changed(table.put(check.suspicion, now));
            }
            List<Member> candidates = table.others(MemberState.ALIVE).stream()
                    .map(MemberRecord::member)
                    .collect(Collectors.toCollection(ArrayList::new));
            helpers = pick(candidates, config.indirectProbes());
            request =
                    new PingReq(table.self(), target, check.number, dissemination.take(MAX_PIGGYBACK, table.counted()));
        }
        LOG.log(
                System.Logger.Level.DEBUG,
                () -> target + " refuses connections; asking " + helpers.size() + " members");
        for (Member helper : helpers) {
            messenger.request(helper.address(), request).thenAccept(this::mergeAck);
        }
        scheduler.schedule(config.probeTimeout(), () -> ping(check, attempt + 1));
    }

    private Message handlePing(Ping ping) {
        synchronized (lock) {
            mergeLocked(ping.from(), ping.gossip());
            if (!ping.target().equals(self.uuid())) {
                return new Failure("this is not " + ping.target());
            }
            return new PingAck(gossipFor(ping.from().member()));
        }
    }

    /** Answers at once; pings the target and, if it answers, sends an {@link IndirectAck} back. */
    private Message handlePingReq(PingReq request) {
        Ping ping;
        PingAck answer;
        synchronized (lock) {
            mergeLocked(request.from(), request.gossip());
            ping = new Ping(table.self(), request.target().uuid(), gossipFor(request.target()));
            answer = new PingAck(gossipFor(request.from().member()));
        }
        Member requester = request.from().member();
        messenger
                .request(request.target().address(), ping, config.probeTimeout())
                .thenAccept(response -> {
                    if (response instanceof PingAck ack) {
                        List<MemberRecord> gossip;
                        synchronized (lock) {
                            mergeLocked(ack.gossip());
                            gossip = gossipFor(requester);
                        }
                        messenger.request(requester.address(), new IndirectAck(request.probe(), gossip));
                    }
                });
        return answer;
    }

    private Message handleIndirectAck(IndirectAck ack) {
        synchronized (lock) {
            mergeLocked(ack.gossip());
            if (probe != null && probe.number() == ack.probe()) {
                probeAcked = true;
            }
            for (Check check : checks.values()) {
                if (check.number == ack.probe()) {
                    check.reached = true;
                }
            }
        }
        return new Ack();
    }

    /** Caller holds the lock. Next member of a shuffled round, reshuffled when the round ends. */
    private Member nextTarget() {
        for (int round = 0; round < 2; round++) {
            while (probeIndex < probeOrder.size()) {
                String uuid = probeOrder.get(probeIndex++);
                var record = table.get(uuid);
                if (record.isPresent() && record.get().state().counted() && !uuid.equals(self.uuid())) {
                    return record.get().member();
                }
            }
            probeOrder.clear();
            table.all().stream()
                    .filter(r -> r.state().counted() && !r.uuid().equals(self.uuid()))
                    .map(MemberRecord::uuid)
                    .forEach(probeOrder::add);
            shuffle(probeOrder);
            probeIndex = 0;
        }
        return null;
    }

    // --- push-pull and partition healing ------------------------------------------------------

    /**
     * Run every {@code syncInterval}: exchanges member lists with a random alive member, and with
     * one discovery address no counted member has (a member lost during a network cut, a node that
     * started alone). May block briefly on discovery.
     */
    void sync() {
        if (!running || !joined) {
            return;
        }
        Address peer = null;
        Set<Address> known = new HashSet<>();
        synchronized (lock) {
            List<MemberRecord> alive = table.others(MemberState.ALIVE);
            if (!alive.isEmpty()) {
                peer = alive.get(random.nextInt(alive.size())).member().address();
            }
            view.members().forEach(m -> known.add(m.address()));
            known.add(self.address());
        }
        if (peer != null) {
            pushPull(peer);
        }
        List<Address> unknown = discovery.candidates().stream()
                .filter(a -> !known.contains(a))
                .distinct()
                .toList();
        if (!unknown.isEmpty()) {
            Address target;
            synchronized (lock) {
                target = unknown.get(random.nextInt(unknown.size()));
            }
            pushPull(target);
        }
    }

    // --- leaving ------------------------------------------------------------------------------

    /**
     * Lets listeners hand their data over, then marks this node {@link MemberState#LEFT} and tells
     * every member, waiting at most a call timeout for them. Blocks the calling task through the
     * scheduler; call once, before {@link #stop()}.
     */
    public void leave() {
        List<Member> remaining;
        synchronized (lock) {
            if (!joined || leaving) {
                return;
            }
            leaving = true;
            remaining = view.without(self.uuid()).members();
        }
        if (remaining.isEmpty()) {
            return;
        }
        listeners.forEach(l -> l.leaving(remaining));
        List<MemberRecord> left;
        synchronized (lock) {
            MemberRecord record = table.put(table.self().with(MemberState.LEFT), clock.nanos());
            listeners.forEach(l -> l.memberChanged(record));
            left = List.of(record);
        }
        List<CompletableFuture<Message>> sent = remaining.stream()
                .map(m -> messenger.request(m.address(), new Sync(config.clusterName(), left.getFirst(), left)))
                .toList();
        for (CompletableFuture<Message> f : sent) {
            try {
                scheduler.await(f);
            } catch (ExecutionException e) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "A member did not hear of the departure: "
                                + (e.getCause() == null
                                        ? "unknown"
                                        : e.getCause().getClass().getSimpleName()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** Stops probing, syncing and joining; incoming messages are still merged until the messenger stops. */
    public void stop() {
        running = false;
        synchronized (lock) {
            timers.forEach(Scheduler.Cancellable::cancel);
            timers = List.of();
        }
    }

    private static Runnable guarded(String name, Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (RuntimeException e) {
                LOG.log(System.Logger.Level.WARNING, "Membership " + name + " failed", e);
            }
        };
    }

    // --- merging ------------------------------------------------------------------------------

    private void mergeAck(Message response) {
        if (response instanceof PingAck ack) {
            merge(ack.gossip());
        }
    }

    private void merge(Collection<MemberRecord> heard) {
        synchronized (lock) {
            mergeLocked(heard);
        }
    }

    /** Caller holds the lock. */
    private void mergeLocked(Collection<MemberRecord> heard) {
        long now = clock.nanos();
        for (MemberRecord record : heard) {
            mergeOne(record, now);
        }
        updateView();
    }

    /**
     * Caller holds the lock. Merges one record; a later process of a counted member (a restart with
     * the same identity) is announced to the listeners before the record's own change.
     */
    private void mergeOne(MemberRecord record, long now) {
        boolean restart = table.isRestart(record);
        Optional<MemberRecord> change = table.merge(record, now);
        if (restart && change.isPresent()) {
            LOG.log(
                    System.Logger.Level.INFO,
                    () -> record.member() + " restarted with the same identity (generation " + record.generation()
                            + ")");
            listeners.forEach(l -> l.memberRestarted(record.member()));
        }
        change.ifPresent(this::changed);
    }

    /**
     * Caller holds the lock. Merges what a member says about itself, first-hand, then what it heard;
     * the view changes once, after both.
     */
    private void mergeLocked(MemberRecord from, Collection<MemberRecord> heard) {
        long now = clock.nanos();
        Contact contact = contacts.computeIfAbsent(from.uuid(), uuid -> new Contact());
        contact.heard = now;
        boolean refused = contact.refused == from.generation();
        // The last messages of a process that dies can arrive just after the refusal: they prove nothing.
        boolean late = refused && now - contact.refusedAt <= retryGap().toNanos();
        if (!late) {
            Check check = checks.get(from.uuid());
            if (check != null && check.suspicion != null) {
                check.reached = true;
            }
            if (refused) {
                contact.oneWay = from.generation();
            }
        }
        table.claimAddress(from, now).forEach(this::changed);
        mergeOne(from, now);
        mergeLocked(heard);
    }

    /** Caller holds the lock. Spreads a record that changed here, and tells the listeners. */
    private void changed(MemberRecord record) {
        observePolicy(record);
        releaseIfHolderGone();
        dissemination.add(record);
        boolean isSelf = record.uuid().equals(self.uuid());
        if (record.state().counted() && !isSelf && !probeOrder.contains(record.uuid())) {
            // A newcomer joins the current round at a random place.
            probeOrder.add(probeIndex + random.nextInt(probeOrder.size() - probeIndex + 1), record.uuid());
        }
        listeners.forEach(l -> l.memberChanged(record));
        switch (record.state()) {
            case ALIVE ->
                LOG.log(
                        isSelf ? System.Logger.Level.INFO : System.Logger.Level.DEBUG,
                        () -> isSelf
                                ? "Refuted a suspicion about this node: incarnation " + record.incarnation()
                                : record.member() + " is alive, incarnation " + record.incarnation());
            case SUSPECT -> {
                LOG.log(System.Logger.Level.INFO, () -> record.member() + " is suspected");
                scheduler.execute("check-" + record.member().address(), () -> check(record.uuid()));
            }
            case DEAD -> LOG.log(System.Logger.Level.WARNING, () -> record.member() + " is declared dead");
            case LEFT -> LOG.log(System.Logger.Level.INFO, () -> record.member() + " left");
        }
    }

    /** Caller holds the lock. Publishes the view when the counted members changed. */
    private void updateView() {
        if (!joined || leaving) {
            return;
        }
        ClusterView next = table.view();
        ClusterView previous = view;
        if (next.equals(previous)) {
            return;
        }
        view = next;
        listeners.forEach(l -> l.viewChanged(previous, next));
        LOG.log(System.Logger.Level.INFO, () -> describe(next));
    }

    /**
     * Caller holds the lock. Changes to piggyback on a message to {@code peer}: first what this node
     * holds against the peer, if anything, so that it can refute it, then the pending changes.
     */
    private List<MemberRecord> gossipFor(Member peer) {
        List<MemberRecord> gossip = new ArrayList<>();
        table.get(peer.uuid()).filter(r -> r.state() != MemberState.ALIVE).ifPresent(gossip::add);
        boolean accused = !gossip.isEmpty();
        for (MemberRecord r : dissemination.take(MAX_PIGGYBACK - gossip.size(), table.counted())) {
            if (!(accused && r.uuid().equals(peer.uuid()))) {
                gossip.add(r);
            }
        }
        return gossip;
    }

    /** Caller holds the lock. Up to {@code count} distinct members drawn from {@code from}, which is reordered. */
    private List<Member> pick(List<Member> from, int count) {
        int n = Math.min(count, from.size());
        for (int i = 0; i < n; i++) {
            int j = i + random.nextInt(from.size() - i);
            Member swap = from.get(i);
            from.set(i, from.get(j));
            from.set(j, swap);
        }
        return List.copyOf(from.subList(0, n));
    }

    /** Caller holds the lock. Fisher–Yates with the injected generator. */
    private void shuffle(List<String> list) {
        for (int i = list.size() - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            String swap = list.get(i);
            list.set(i, list.get(j));
            list.set(j, swap);
        }
    }

    private static String describe(ClusterView view) {
        return "Members (" + view.members().size() + "): "
                + view.members().stream().map(Member::toString).collect(Collectors.joining(", "));
    }
}
