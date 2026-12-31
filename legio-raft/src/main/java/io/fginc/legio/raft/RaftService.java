package io.fginc.legio.raft;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.CpSnapshot;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Consensus;
import io.fginc.legio.engine.Consensus.Membership;
import io.fginc.legio.engine.Consensus.Network;
import io.fginc.legio.engine.Consensus.Participant;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.raft.RaftMessages.AppendResponse;
import io.fginc.legio.raft.RaftMessages.ForwardResponse;
import io.fginc.legio.raft.RaftMessages.QueryRequest;
import io.fginc.legio.raft.RaftMessages.SnapshotResponse;
import io.fginc.legio.raft.RaftMessages.SubmitRequest;
import io.fginc.legio.raft.RaftMessages.VoteResponse;
import io.fginc.legio.raft.RaftMessages.WatchRequest;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.spi.StateMachine;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * The Raft groups of a member when the cluster has CP members: forms them with the first CP
 * members, runs their timers, serves their messages, forwards the operations of a member that does
 * not lead, and replaces a CP member that left for good.
 *
 * <p><b>Fixed voters.</b> With an explicit list only the named members participate,
 * regardless of data placement. Initial formation requires all of them. Review never
 * shrinks the configuration or promotes substitutes based on membership suspicions.
 *
 * <p><b>Automatic CP members.</b> The candidates are the data members that publish a Raft id ({@link
 * Participant#storageId()}), in the order of their process start ({@link Participant#generation()}), then of
 * their uuid: the order in which they joined, which every member computes the same way from the
 * same records, and which a newcomer never changes for the members already there. The first
 * {@code count} of them form the groups.
 *
 * <p><b>Formation.</b> Each of the first {@code count} publishes the identifier of that list
 * ({@code p:<id>}); once all of them have published the same one for {@link
 * RaftSettings#bootSettle()}, each forms the groups with that list as their initial members and
 * keeps it ({@code b:<id>}). A member formed with a list never forms with another one, and every
 * Raft message carries the list's identifier, so two lists computed from different views never mix.
 *
 * <p><b>Joining.</b> A member that has not formed and sees a candidate publish groups already
 * formed ({@code b:<id>} or {@code a:<id>}) joins them and keeps their identifier, durably: as an
 * initial member if the list is one it proposed itself, otherwise without a copy until a leader
 * adds it. From then on it never proposes, so the members cut off from the CP members by a network
 * partition cannot agree on a second formation, even after a restart. A member publishes {@code
 * a:<id>} only once it holds a copy. The one case left is a set of at least {@code count} data
 * members that never saw any formation: started apart from the CP members, they form their own.
 *
 * <p><b>Replacement.</b> The leader of each group checks every {@link RaftSettings#review()}
 * whether one of its CP members left for good (dead or left in the membership, or restarted with
 * another Raft id); if so it removes it, then adds the first candidate that is not a CP member,
 * each change in its own log entry, never two in flight. The Raft id names a CP member: one that
 * comes back on its disk under another uuid or address is the same CP member.
 */
public final class RaftService implements Consensus {

    private static final System.Logger LOG = System.getLogger(RaftService.class.getName());

    private final int count;
    private final List<String> voters;
    private final RaftSettings settings;
    private final Member member;
    private final Membership membership;
    private final Network messenger;
    private final ServiceScheduler scheduler;
    private final Clock clock;
    private final RandomGenerator random;
    private final RaftStore store;
    private final Peer self;
    private final Map<String, RaftNode> groups = new LinkedHashMap<>();

    /** The operations of this member in progress: their timers stop with it, so {@link #stop} ends them. */
    private final Set<Operation> operations = ConcurrentHashMap.newKeySet();

    private volatile boolean running;
    private ServiceScheduler.Cancellable ticker;
    /** The proposal this member publishes, and since when every member of it agrees; -1: not yet. */
    private String proposal;

    private long agreedSince = -1;
    /** The lists this member proposed, by identifier: if others form one of them, it is among its initial members. */
    private final Map<String, List<Peer>> proposed = new HashMap<>();

    /** The members that publish a Raft id, by that id, as of the last tick: read without any lock. */
    private volatile Map<String, Member> holders = Map.of();

    private String published;
    private final EngineRegistry.Client registry;
    private int nextTarget;

    /**
     * @param count    the number of CP members, at least 3
     * @param member   this member
     * @param store    where this member keeps its Raft state
     */
    public RaftService(
            int count,
            RaftSettings settings,
            Member member,
            Membership membership,
            Network messenger,
            ServiceScheduler scheduler,
            Clock clock,
            RandomGenerator random,
            RaftStore store) {
        this(count, settings, member, membership, messenger, scheduler, clock, random, store, List.of(), null);
    }

    /** Fixed voters may also be lite. Empty selects the automatic data-member policy. */
    public RaftService(
            int count,
            RaftSettings settings,
            Member member,
            Membership membership,
            Network messenger,
            ServiceScheduler scheduler,
            Clock clock,
            RandomGenerator random,
            RaftStore store,
            List<String> voters,
            Supplier<String> ids) {
        this.voters = List.copyOf(voters);
        if (count < 3) {
            throw new IllegalArgumentException("CP groups need at least 3 CP members: " + count);
        }
        this.count = count;
        this.settings = settings;
        this.member = member;
        this.membership = membership;
        this.messenger = messenger;
        this.scheduler = scheduler;
        this.clock = clock;
        this.random = random;
        this.store = store;
        this.self = new Peer(store.raftId(), member);
        registry = voters.isEmpty()
                ? null
                : new EngineRegistry.Client(
                        group(EngineRegistry.GROUP, RegistryMachine::new), scheduler, settings.operationTimeout(), ids);
    }

    @Override
    public EngineHost.Registry registry(String service) {
        if (registry == null) throw new IllegalStateException("The engine registry needs fixed voters");
        return new EngineRegistry(registry, service);
    }

    @Override
    public RaftGroup group(String name, Supplier<StateMachine> stateMachine) {
        RaftNode node;
        synchronized (groups) {
            node = groups.get(name);
            if (node == null) {
                node = new RaftNode(name, this, stateMachine, store.group(name));
                groups.put(name, node);
            }
        }
        RaftStore.Boot boot = store.boot();
        if (boot != null) {
            node.boot(boot.id(), boot.peers());
        }
        return node;
    }

    /** The groups of this member, in creation order. */
    List<RaftNode> nodes() {
        synchronized (groups) {
            return List.copyOf(groups.values());
        }
    }

    RaftNode node(String name) {
        synchronized (groups) {
            return groups.get(name);
        }
    }

    /** Every group as this member sees it. */
    public List<CpGroupInfo> status() {
        return nodes().stream().map(RaftNode::status).toList();
    }

    /** Local, bounded observations, without a Raft query or a log entry. */
    public List<CpSnapshot.Group> observations() {
        return nodes().stream().map(RaftNode::observation).toList();
    }

    /** This member's Raft id. */
    public String raftId() {
        return self.id();
    }

    // --- lifecycle ----------------------------------------------------------------------------

    /** Declares the Raft messages and their handlers; before the messenger starts. */
    public void registerHandlers() {
        messenger.register(RaftMessages.VoteRequest.TYPE, r -> {
            RaftNode node = node(r.group());
            return node == null ? new VoteResponse(0, false) : node.onVote(r);
        });
        messenger.register(RaftMessages.VoteResponse.TYPE);
        messenger.register(RaftMessages.AppendRequest.TYPE, r -> {
            RaftNode node = node(r.group());
            return node == null ? new AppendResponse(0, false, RaftMessages.REFUSED, r.round()) : node.onAppend(r);
        });
        messenger.register(RaftMessages.AppendResponse.TYPE);
        messenger.register(RaftMessages.SnapshotRequest.TYPE, r -> {
            RaftNode node = node(r.group());
            return node == null ? new SnapshotResponse(0, RaftMessages.REFUSED) : node.onSnapshot(r);
        });
        messenger.register(RaftMessages.SnapshotResponse.TYPE);
        messenger.register(
                SubmitRequest.TYPE, r -> serve(r.group(), Kind.SUBMIT, r.command(), Duration.ZERO, r.timeoutMillis()));
        messenger.register(
                QueryRequest.TYPE, r -> serve(r.group(), Kind.QUERY, r.query(), Duration.ZERO, r.timeoutMillis()));
        messenger.register(
                WatchRequest.TYPE,
                r -> serve(
                        r.group(),
                        Kind.WATCH,
                        r.query(),
                        Duration.ofMillis(Math.max(0, Math.min(r.waitMillis(), r.timeoutMillis()))),
                        r.timeoutMillis()));
        messenger.register(ForwardResponse.TYPE);
    }

    /**
     * Publishes the Raft id of a member whose disk makes it a CP member; before the member joins. The
     * others then never see it without its id, which a leader would take for the loss of a CP member.
     * Any other member publishes at its first tick: an id without the formation it belongs to could
     * let members that have not seen that formation propose their own.
     */
    void announce() {
        if (store.boot() != null && eligible(member)) {
            String state = state();
            if (!state.isEmpty()) {
                publish(state);
            }
        }
    }

    /** Starts the timers; once the member joined the cluster. */
    public void start() {
        running = true;
        RaftStore.Boot boot = store.boot();
        if (boot != null) {
            nodes().forEach(n -> n.boot(boot.id(), boot.peers()));
        }
        if (count % 2 == 0) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    count + " CP members tolerate the loss of as many as " + (count - 1)
                            + " do: an odd count is preferable");
        }
        ticker = scheduler.repeat(settings.tick(), this::tick);
    }

    /** Stops the timers and fails the operations in progress. */
    public void stop() {
        running = false;
        if (ticker != null) {
            ticker.cancel();
        }
        operations.forEach(Operation::stop);
        nodes().forEach(RaftNode::close);
    }

    private void tick() {
        if (!running) {
            return;
        }
        try {
            long now = now();
            holders = publishedIds();
            form(now);
            for (RaftNode node : nodes()) {
                node.tick(now);
            }
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "CP groups tick failed", e);
        }
    }

    // --- formation and CP members ----------------------------------------------------------------

    /** A data member that can be a CP member, with what orders it. */
    private record Candidate(Peer peer, long generation, String boot) {}

    private boolean eligible(Member candidate) {
        return voters.isEmpty() ? !candidate.lite() : voters.contains(candidate.uuid());
    }

    /** Counted, eligible members that publish a Raft id. */
    private List<Candidate> candidates() {
        List<Candidate> list = new ArrayList<>();
        for (Participant r : membership.participants()) {
            if (r.storageId() != null && eligible(r.member())) {
                list.add(new Candidate(new Peer(r.storageId(), r.member()), r.generation(), r.formation()));
            }
        }
        list.sort(Comparator.comparingLong(Candidate::generation)
                .thenComparing(c -> c.peer().member().uuid()));
        return list;
    }

    /** The member that holds each published Raft id: its latest process when the view still counts an earlier one. */
    private Map<String, Member> publishedIds() {
        Map<String, Participant> latest = new HashMap<>();
        for (Participant r : membership.participants()) {
            if (r.storageId() != null) {
                latest.merge(r.storageId(), r, (a, b) -> a.generation() >= b.generation() ? a : b);
            }
        }
        Map<String, Member> members = new HashMap<>();
        latest.forEach((id, r) -> members.put(id, r.member()));
        return Map.copyOf(members);
    }

    /** The identifier of a list of initial CP members. */
    static String bootId(List<Peer> peers) {
        long h = 0xcbf29ce484222325L;
        for (Peer p : peers) {
            for (int i = 0; i < p.id().length(); i++) {
                h = (h ^ p.id().charAt(i)) * 0x100000001b3L;
            }
            h = (h ^ ';') * 0x100000001b3L;
        }
        return Long.toHexString(h);
    }

    /**
     * Forms the groups with the first CP members, or joins the groups others formed; publishes this
     * member's state.
     */
    private void form(long now) {
        if (!eligible(member)) {
            return;
        }
        RaftStore.Boot boot = store.boot();
        if (boot == null || boot.peers().isEmpty()) {
            List<Candidate> candidates = candidates();
            // Wait for every data member's Raft id: one that arrives late may come first in the order.
            boolean complete =
                    voters.isEmpty() ? candidates.size() == membership.dataMemberCount() : candidates.size() == count;
            List<Peer> initial = complete && candidates.size() >= count
                    ? candidates.subList(0, count).stream().map(Candidate::peer).toList()
                    : null;
            String id = initial == null ? null : bootId(initial);
            boolean mine = initial != null && RaftNode.contains(initial, self.id());
            if (boot == null) {
                String formed = formed(candidates, id);
                if (formed != null) {
                    join(formed, mine && formed.equals(id) ? initial : proposed.get(formed));
                } else if (mine) {
                    propose(now, candidates.subList(0, count), id, initial);
                } else {
                    proposal = null;
                }
            } else if (mine && boot.id().equals(id)) {
                // joined through an Append before its own formation: now knows the initial members
                install(id, initial);
            }
        }
        publish(state());
    }

    /**
     * The groups the visible candidates formed or joined: {@code id} when one of them publishes it,
     * otherwise the first one published, in candidate order; null when none.
     */
    private static String formed(List<Candidate> candidates, String id) {
        String first = null;
        for (Candidate c : candidates) {
            String b = c.boot();
            if (b.startsWith("b:") || b.startsWith("a:")) {
                String formed = b.substring(2);
                if (formed.equals(id)) {
                    return formed;
                }
                if (first == null) {
                    first = formed;
                }
            }
        }
        return first;
    }

    /** Proposes {@code id}, the list of the first CP members; forms the groups once all agree for {@code bootSettle}. */
    private void propose(long now, List<Candidate> first, String id, List<Peer> initial) {
        if (!id.equals(proposal)) {
            proposal = id;
            proposed.put(id, initial);
            agreedSince = -1;
        }
        if (!agreed(first, id)) {
            agreedSince = -1;
        } else if (agreedSince < 0) {
            agreedSince = now;
        } else if (now - agreedSince >= settings.bootSettle().toNanos()) {
            install(id, initial);
        }
    }

    /**
     * Joins the groups of {@code id} that other members formed: as one of their initial members
     * when {@code initial} lists this member, otherwise without a copy until a leader adds it.
     * Either way, this member never proposes other groups after it.
     */
    private void join(String id, List<Peer> initial) {
        if (initial != null && RaftNode.contains(initial, self.id())) {
            install(id, initial);
            return;
        }
        if (keep(id)) {
            bootAll(id);
        }
        LOG.log(System.Logger.Level.INFO, () -> "Joined the CP groups formed by the CP members " + id);
    }

    /**
     * What this member publishes: {@code b:} when it formed the groups, {@code a:} when it holds a
     * copy of groups others formed, {@code p:} while it proposes a list, empty otherwise.
     */
    private String state() {
        RaftStore.Boot boot = store.boot();
        if (boot == null) {
            return proposal == null ? "" : "p:" + proposal;
        }
        if (!boot.peers().isEmpty()) {
            return "b:" + boot.id();
        }
        return nodes().stream().anyMatch(RaftNode::holdsCopy) ? "a:" + boot.id() : "";
    }

    /** Whether every one of {@code initial} publishes {@code id}, proposed or formed. */
    private static boolean agreed(List<Candidate> initial, String id) {
        for (Candidate c : initial) {
            String b = c.boot();
            if (!(b.equals("p:" + id) || b.equals("b:" + id) || b.equals("a:" + id))) {
                return false;
            }
        }
        return true;
    }

    private void install(String id, List<Peer> initial) {
        try {
            store.saveBoot(new RaftStore.Boot(id, initial));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot keep the CP members", e);
        }
        LOG.log(System.Logger.Level.INFO, () -> "Formed the CP groups with the CP members " + initial);
        proposal = null;
        proposed.clear();
        nodes().forEach(n -> n.boot(id, initial));
    }

    /**
     * Keeps the identifier of groups that others formed, before this member answers in one of them.
     * True when it had none: the caller then calls {@link #bootAll}.
     */
    boolean keep(String id) {
        if (store.boot() != null) {
            return false;
        }
        try {
            store.saveBoot(new RaftStore.Boot(id, List.of()));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot keep the CP members", e);
        }
        return true;
    }

    /** Every group of this member joins {@code id}. Locks each group in turn: call it without the lock of any. */
    void bootAll(String id) {
        nodes().forEach(n -> n.boot(id, List.of()));
    }

    private void publish(String state) {
        if (!state.equals(published)) {
            membership.publish(self.id(), state);
            published = state;
        }
    }

    /**
     * On the leader of {@code node}: removes a CP member that left for good, or adds the next
     * candidate while the group has fewer than {@code count} members. One change at a time.
     */
    void review(RaftNode node) {
        if (!voters.isEmpty() || !running || !node.canChangeMembers()) {
            return;
        }
        List<Peer> peers = node.peers();
        Map<String, Participant> records = new HashMap<>();
        for (Participant r : membership.participants()) records.put(r.member().uuid(), r);
        Set<String> held = publishedIds().keySet();
        Set<String> seen = new HashSet<>();
        for (Peer p : peers) {
            // one storage listed twice would count twice in the majorities
            boolean twice = !seen.add(p.id());
            if (!twice && (p.id().equals(self.id()) || held.contains(p.id()))) continue;
            Participant r = records.get(p.member().uuid());
            // counted, but its Raft id has not reached this member yet: wait for it
            boolean unknown = r != null && r.storageId() == null;
            if (twice || !unknown) {
                List<Peer> next = new ArrayList<>(peers);
                next.remove(p);
                node.changeMembers(peers, List.copyOf(next));
                return;
            }
        }
        if (peers.size() < count) {
            for (Candidate c : candidates()) {
                boolean member = false;
                for (Peer p : peers) {
                    if (p.id().equals(c.peer().id())
                            || p.member().uuid().equals(c.peer().member().uuid())) {
                        member = true;
                        break;
                    }
                }
                if (!member) {
                    List<Peer> next = new ArrayList<>(peers);
                    next.add(c.peer());
                    node.changeMembers(peers, List.copyOf(next));
                    return;
                }
            }
        }
    }

    /** The members that formed or joined the CP groups, as their attributes say: whom to ask. */
    List<Member> formedMembers() {
        List<Member> list = new ArrayList<>();
        for (Candidate c : candidates()) {
            if (c.boot().startsWith("b:") || c.boot().startsWith("a:")) {
                list.add(c.peer().member());
            }
        }
        return list;
    }

    // --- operations -----------------------------------------------------------------------------

    /** A command or query refused before it is sent: it is larger than a message carries. Trying again fails the same way. */
    static final class TooLarge extends LegioException implements io.fginc.legio.spi.ConsensusGroup.Refused {
        private static final long serialVersionUID = 1L;

        TooLarge(String message) {
            super(message);
        }
    }

    /** A call on a member that has stopped. */
    static final class Stopped extends LegioException implements io.fginc.legio.spi.ConsensusGroup.Stopped {
        private static final long serialVersionUID = 1L;

        Stopped(String group) {
            super("This member has stopped: nothing was sent to CP group " + group);
        }
    }

    /** What an operation does on the leader. */
    enum Kind {
        SUBMIT,
        QUERY,
        WATCH
    }

    /**
     * Runs a submit, a query or a watch waiting up to {@code wait} on the leader of {@code node},
     * from this member, retrying until the timeout; refuses at once a payload larger than a message
     * carries ({@link TooLarge}). {@code repeat} gives what to send in place of {@code payload} once an
     * attempt may have been applied without an answer. Fails when this member stops, at once with {@link
     * Stopped} if it has.
     */
    CompletableFuture<byte[]> operate(
            RaftNode node, Kind kind, byte[] payload, Supplier<byte[]> repeat, Duration wait) {
        if (payload.length > messenger.maxItemBytes()) {
            // a command the leader could not send to its followers: the group would stop there
            return CompletableFuture.failedFuture(new TooLarge("A CP " + (kind == Kind.SUBMIT ? "command" : "query")
                    + " of " + payload.length + " bytes is larger than one message between members carries, "
                    + messenger.maxItemBytes() + " bytes (maxMessageBytes, LEGIO_MAX_MESSAGE_BYTES)"));
        }
        Operation op = new Operation(
                node,
                kind,
                payload,
                repeat,
                wait,
                now() + settings.operationTimeout().toNanos());
        operations.add(op); // before the check: stop() sees it, or this call sees the stop
        op.result.whenComplete((r, e) -> operations.remove(op));
        if (!running) {
            op.result.completeExceptionally(new Stopped(node.name()));
            return op.result;
        }
        op.timer = scheduler.schedule(settings.operationTimeout(), op::expire);
        op.attempt();
        return op.result;
    }

    /** One operation of this member, tried on the leader it knows, or on CP members in turn. */
    private final class Operation {
        final RaftNode node;
        final Kind kind;
        byte[] payload;
        /** What to send once an attempt may have been applied; null when {@link #payload} is it already. */
        Supplier<byte[]> repeat;

        final Duration wait;
        final long deadline;
        final CompletableFuture<byte[]> result = new CompletableFuture<>();
        ServiceScheduler.Cancellable timer;

        Operation(RaftNode node, Kind kind, byte[] payload, Supplier<byte[]> repeat, Duration wait, long deadline) {
            this.node = node;
            this.kind = kind;
            this.payload = payload;
            this.repeat = repeat;
            this.wait = wait;
            this.deadline = deadline;
            result.whenComplete((r, e) -> {
                if (timer != null) {
                    timer.cancel();
                }
            });
        }

        void expire() {
            result.completeExceptionally(new LegioException("No leader of CP group " + node.name()
                    + " answered within " + settings.operationTimeout()
                    + ": a majority of the CP members may be unreachable"
                    + (kind == Kind.SUBMIT ? " (the command may still be applied)" : "")));
        }

        void stop() {
            result.completeExceptionally(new LegioException("This member stopped before CP group " + node.name()
                    + " answered" + (kind == Kind.SUBMIT ? " (the command may still be applied)" : "")));
        }

        void attempt() {
            if (result.isDone()) {
                return;
            }
            long remaining = deadline - now();
            if (remaining <= 0) {
                expire();
                return;
            }
            if (node.isLeader()) {
                long left = Math.max(0, remaining - settings.electionMin().toNanos());
                CompletableFuture<byte[]> local = local(node, kind, payload, shorter(wait, left));
                local.whenComplete((value, error) -> {
                    if (error == null) {
                        result.complete(value);
                    } else if (error instanceof RaftNode.NotLeader lost) {
                        if (lost.uncertain) {
                            mayHaveApplied();
                        }
                        retry(settings.retry());
                    } else {
                        result.completeExceptionally(error);
                    }
                });
                return;
            }
            Member target = node.leaderMember();
            if (target == null || target.uuid().equals(member.uuid())) {
                target = nextTarget(node);
            }
            if (target == null) {
                retry(settings.retry());
                return;
            }
            // A lost message or a member that does not answer must not hold the whole operation: try
            // again after the shortest election timeout, longer than a commit that resends a lost append,
            // or after the wait of a watch and that timeout.
            long waitMillis = kind == Kind.WATCH
                    ? shorter(
                                    wait,
                                    Math.max(
                                            0,
                                            remaining - settings.electionMin().toNanos()))
                            .toMillis()
                    : 0;
            long millis = Math.max(
                    1,
                    Math.min(
                            Duration.ofNanos(remaining).toMillis(),
                            waitMillis + settings.electionMin().toMillis()));
            Message request = switch (kind) {
                case SUBMIT -> new SubmitRequest(node.name(), payload, millis);
                case QUERY -> new QueryRequest(node.name(), payload, millis);
                case WATCH -> new WatchRequest(node.name(), payload, waitMillis, millis);
            };
            Member asked = target;
            messenger
                    .request(
                            target.address(), request, Duration.ofMillis(millis).plus(settings.rpcTimeout()))
                    .whenComplete((answer, error) -> answered(asked, answer, error));
        }

        private void mayHaveApplied() {
            if (repeat != null) {
                payload = repeat.get();
                repeat = null;
            }
        }

        private void answered(Member asked, Message answer, Throwable error) {
            if (!(answer instanceof ForwardResponse r)) {
                Throwable cause = error instanceof CompletionException ? error.getCause() : error;
                if (!(cause instanceof ConnectException)) { // no connection: nothing was sent
                    mayHaveApplied();
                }
                node.hint(null);
                retry(settings.retry());
                return;
            }
            switch (r.status()) {
                case ForwardResponse.DONE -> {
                    // only the leader answers DONE: a member outside the group learns it this way
                    node.hint(asked);
                    result.complete(r.result() == null ? new byte[0] : r.result());
                }
                case ForwardResponse.NOT_LEADER -> follow(asked, r.leader());
                case ForwardResponse.REJECTED ->
                    result.completeExceptionally(new RaftNode.Rejected(
                            r.result() == null
                                    ? "CP group " + node.name() + " refused the operation"
                                    : new String(r.result(), StandardCharsets.UTF_8)));
                default -> {
                    mayHaveApplied();
                    if (r.leader() == null) {
                        retry(settings.retry());
                    } else {
                        follow(asked, r.leader());
                    }
                }
            }
        }

        /** Tries again on {@code leader}, which {@code asked} named; null when it knew none. */
        private void follow(Member asked, Member leader) {
            node.hint(leader);
            boolean elsewhere = leader != null && !leader.uuid().equals(asked.uuid());
            retry(elsewhere ? Duration.ZERO : settings.retry());
        }

        private void retry(Duration delay) {
            if (result.isDone()) {
                return;
            }
            if (delay.isZero()) {
                scheduler.execute("cp-retry", this::attempt);
            } else {
                scheduler.schedule(delay, this::attempt);
            }
        }
    }

    private static Duration shorter(Duration wait, long nanos) {
        return wait.toNanos() <= nanos ? wait : Duration.ofNanos(nanos);
    }

    private static CompletableFuture<byte[]> local(RaftNode node, Kind kind, byte[] payload, Duration wait) {
        return switch (kind) {
            case SUBMIT -> node.submitLocal(payload);
            case QUERY -> node.queryLocal(payload);
            case WATCH -> node.watchLocal(payload, wait);
        };
    }

    /** The next member to ask when the leader is unknown: the group's members in turn, this one excluded. */
    private Member nextTarget(RaftNode node) {
        List<Member> members = new ArrayList<>(node.members());
        members.removeIf(m -> m.uuid().equals(member.uuid()));
        if (members.isEmpty()) {
            return null;
        }
        // a suspected member is likely not to answer: ask the others first
        java.util.Set<String> alive = new java.util.HashSet<>();
        for (Participant r : membership.participants()) {
            if (r.alive()) {
                alive.add(r.member().uuid());
            }
        }
        List<Member> answering =
                members.stream().filter(m -> alive.contains(m.uuid())).toList();
        if (!answering.isEmpty()) {
            members = new ArrayList<>(answering);
        }
        synchronized (this) {
            nextTarget = (nextTarget + 1) % members.size();
            return members.get(nextTarget);
        }
    }

    /** Serves a forwarded operation: on the leader only, blocking until done or the timeout. */
    private Message serve(String group, Kind kind, byte[] payload, Duration wait, long timeoutMillis) {
        RaftNode node = node(group);
        if (node == null || !running) {
            return new ForwardResponse(ForwardResponse.NOT_LEADER, null, null);
        }
        if (!node.isLeader()) {
            return new ForwardResponse(ForwardResponse.NOT_LEADER, node.leaderMember(), null);
        }
        CompletableFuture<byte[]> local = local(node, kind, payload, wait);
        try {
            byte[] result = scheduler.await(local, Duration.ofMillis(Math.max(1, timeoutMillis)));
            return new ForwardResponse(ForwardResponse.DONE, null, result);
        } catch (TimeoutException e) {
            return new ForwardResponse(ForwardResponse.TIMEOUT, null, null);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RaftNode.Rejected rejected) {
                return new ForwardResponse(
                        ForwardResponse.REJECTED, null, rejected.getMessage().getBytes(StandardCharsets.UTF_8));
            }
            boolean uncertain = e.getCause() instanceof RaftNode.NotLeader lost && lost.uncertain;
            return new ForwardResponse(
                    uncertain ? ForwardResponse.TIMEOUT : ForwardResponse.NOT_LEADER, node.leaderMember(), null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ForwardResponse(ForwardResponse.TIMEOUT, null, null);
        }
    }

    // --- context of the nodes --------------------------------------------------------------------

    /** Starts {@code task} now, concurrently with the caller, on this member's scheduler. */
    void execute(String task, Runnable action) {
        scheduler.execute(task, action);
    }

    RaftSettings settings() {
        return settings;
    }

    Peer self() {
        return self;
    }

    long now() {
        return clock.nanos();
    }

    long millis() {
        return clock.millis();
    }

    /** A random number in {@code [0, bound]}. */
    long random(long bound) {
        synchronized (random) {
            return bound <= 0 ? 0 : random.nextLong(bound + 1);
        }
    }

    /**
     * The member that holds the Raft id of {@code peer} now, at its current address; as the peer
     * recorded it while none publishes that id. Takes no lock: called under the lock of a group.
     */
    Member current(Peer peer) {
        Member holder = holders.get(peer.id());
        if (holder != null) {
            return holder;
        }
        for (Member m : membership.members()) {
            if (m.uuid().equals(peer.member().uuid())) {
                return m;
            }
        }
        return peer.member();
    }

    CompletableFuture<Message> send(Peer to, Message message) {
        return messenger.request(current(to).address(), message, settings.rpcTimeout());
    }
}
