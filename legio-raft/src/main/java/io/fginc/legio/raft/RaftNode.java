package io.fginc.legio.raft;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.CpSnapshot;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.raft.RaftMessages.AppendRequest;
import io.fginc.legio.raft.RaftMessages.AppendResponse;
import io.fginc.legio.raft.RaftMessages.SnapshotRequest;
import io.fginc.legio.raft.RaftMessages.SnapshotResponse;
import io.fginc.legio.raft.RaftMessages.VoteRequest;
import io.fginc.legio.raft.RaftMessages.VoteResponse;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.StateMachine;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * One Raft group on one member: the consensus as in the Raft paper, with pre-vote, single-server
 * membership changes, snapshots and ReadIndex reads.
 *
 * <p>Every state change happens under the node's monitor; messages and the completion of futures
 * wait in an outbox until the monitor is released, so that no callback and no network call runs
 * under it. Time-based decisions take {@code now} in nanoseconds from the node's clock, which
 * runs in virtual time in a simulation.
 */
final class RaftNode implements RaftGroup {

    private static final System.Logger LOG = System.getLogger(RaftNode.class.getName());

    private static final byte[] EMPTY = new byte[0];

    /**
     * The highest term a member takes from a peer. Terms grow by one per election: a real cluster
     * never comes near it, and a term above it (a faulty or forged peer) is refused, so that no term
     * can stop the elections by reaching {@link Long#MAX_VALUE}.
     */
    static final long MAX_TERM = 1L << 62;

    /** Let a large state amortize its next snapshot over at least its own size in log entries. */
    private static final int MIN_SNAPSHOT_LOG_BYTES = 16 * 1024 * 1024;

    /** The largest snapshot a follower takes in: the largest array. */
    static final long MAX_SNAPSHOT_BYTES = Integer.MAX_VALUE - 16;

    enum Role {
        FOLLOWER,
        PRE_CANDIDATE,
        CANDIDATE,
        LEADER
    }

    /** The failure of a local operation on a member that is not, or no longer, the leader. */
    static final class NotLeader extends RuntimeException {
        private static final long serialVersionUID = 1L;

        /** Whether a command may be in the log all the same, and be applied under another leader. */
        final boolean uncertain;

        NotLeader(String message, boolean uncertain) {
            super(message, null, false, false);
            this.uncertain = uncertain;
        }
    }

    /**
     * The group refused a command or a query, whose bytes are not one of the state machine's, and
     * nothing was applied; or the state machine failed on the command, the same way on every copy.
     */
    static final class Rejected extends LegioException implements io.fginc.legio.spi.ConsensusGroup.Refused {
        private static final long serialVersionUID = 1L;

        Rejected(String message) {
            super(message);
        }
    }

    /** A write to the storage failed: this copy stopped for good ({@link #failure()}). */
    private static final class StorageFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        StorageFailure(String message) {
            super(message, null, false, false);
        }
    }

    /** What the leader knows of one follower. */
    private static final class Progress {
        final Peer peer;
        long next;
        long match;
        boolean inflight;
        long sentAt;
        long lastAck;
        long ackedRound;
        long sentRound;
        /** The snapshot being sent to this follower, kept until it has all of it; null when none. */
        RaftStorage.Snapshot sending;

        long snapshotOffset;

        Progress(Peer peer, long next, long now) {
            this.peer = peer;
            this.next = next;
            this.lastAck = now;
        }
    }

    private record Pending(long term, CompletableFuture<byte[]> future) {}

    /** A read waiting for the leadership to be confirmed; a watch waits further for an answer until its deadline. */
    private static final class Read {
        final long index;
        final long round;
        final byte[] query;
        final CompletableFuture<byte[]> future;
        final boolean watch;
        final long deadline;
        boolean confirmed;
        long watched = -1;

        Read(long index, long round, byte[] query, CompletableFuture<byte[]> future, boolean watch, long deadline) {
            this.index = index;
            this.round = round;
            this.query = query;
            this.future = future;
            this.watch = watch;
            this.deadline = deadline;
        }
    }

    /** A change of the log on disk, waiting to be written, in log order. */
    private sealed interface LogWrite {}

    private record Appended(long first, List<LogEntry> entries) implements LogWrite {}

    private record Truncated(long index) implements LogWrite {}

    private record Snapshotted(RaftStorage.Snapshot snapshot, List<LogEntry> kept) implements LogWrite {}

    /** A snapshot being received. */
    private record Incoming(long index, long term, ByteArrayOutputStream bytes) {}

    private final String name;
    private final RaftService service;
    private final Supplier<StateMachine> factory;
    private final RaftStorage storage;
    private final RaftSettings settings;
    private final Peer self;

    private String boot;
    private StateMachine machine;
    private long term;
    private String votedFor;
    private final RaftLog log;
    /** The last snapshot of the state machine; the log in memory may hold entries before it, see {@link #publishSnapshot}. */
    private RaftStorage.Snapshot snapshot = new RaftStorage.Snapshot(0, 0, 0, List.of(), EMPTY);

    /** One detached state at a time, from capture through the write of the local snapshot. */
    private boolean snapshotting;

    private Role role = Role.FOLLOWER;
    private Peer leader;
    /** The leader as a forwarded operation last heard of it, on a member that holds no copy. */
    private Member leaderHint;

    private long commitIndex;
    private long lastApplied;
    /** Bytes after the published snapshot up to lastApplied, including any capture in progress. */
    private long appliedBytes;

    private long electionDeadline = Long.MAX_VALUE;
    private long lastLeaderContact;
    private boolean heardFromLeader;
    private long electionRound;
    private final Set<String> votes = new HashSet<>();

    private final Map<String, Progress> progress = new HashMap<>();
    private long round;
    private long termStartIndex;
    /** The log time this leader started from, and its monotonic clock then: see {@link #logTime}. */
    private long timeBase;

    private long timeBaseNanos;
    private long lastHeartbeat;
    private long lastReview;
    private final TreeMap<Long, Pending> pending = new TreeMap<>();
    private final List<Read> reads = new ArrayList<>();
    private Incoming incoming;
    private boolean closed;
    /** Why this copy stopped for good after its storage failed; null while the storage works. */
    private String failure;

    private List<Runnable> outbox = new ArrayList<>();

    /** Writes of the log not yet given to the storage, in log order; taken by {@link #writeBatch}. */
    private List<LogWrite> unwritten = new ArrayList<>();
    /** The last index the storage holds, as the log is now: what the leader counts for itself. */
    private long written;
    /** The lowest index dropped from the log since the current batch was taken. */
    private long droppedSince = Long.MAX_VALUE;
    /** Whether a writer task runs or is about to. */
    private boolean writing;
    /** Held while a batch is taken and written: batches reach the storage in log order. */
    private final Object writer = new Object();

    RaftNode(String name, RaftService service, Supplier<StateMachine> factory, RaftStorage storage) {
        this.name = name;
        this.service = service;
        this.factory = factory;
        this.storage = storage;
        this.settings = service.settings();
        this.self = service.self();
        this.log = new RaftLog(List.of());
        RaftStorage.State state;
        try {
            state = storage.load();
        } catch (IOException e) {
            storageFailed("Cannot read the Raft state of CP group " + name, e);
            state = RaftStorage.State.EMPTY;
        }
        term = state.term();
        votedFor = state.votedFor();
        RaftStorage.Snapshot snapshot = state.snapshot();
        if (snapshot != null) {
            log.compact(snapshot.index(), snapshot.term(), snapshot.time(), snapshot.peers());
            this.snapshot = snapshot;
            machine = factory.get();
            machine.restore(snapshot.data());
            commitIndex = snapshot.index();
            lastApplied = snapshot.index();
        }
        state.entries().forEach(log::append);
        written = log.lastIndex();
    }

    // --- RaftGroup ----------------------------------------------------------------------------

    @Override
    public String name() {
        return name;
    }

    @Override
    public CompletableFuture<byte[]> submit(byte[] command) {
        return submit(command, () -> command);
    }

    @Override
    public CompletableFuture<byte[]> submit(byte[] command, Supplier<byte[]> repeat) {
        return service.operate(this, RaftService.Kind.SUBMIT, command, repeat, Duration.ZERO);
    }

    @Override
    public CompletableFuture<byte[]> query(byte[] query) {
        return service.operate(this, RaftService.Kind.QUERY, query, () -> query, Duration.ZERO);
    }

    @Override
    public CompletableFuture<byte[]> watch(byte[] query, Duration wait) {
        return service.operate(this, RaftService.Kind.WATCH, query, () -> query, wait);
    }

    /**
     * {@inheritDoc}
     *
     * <p>A CP member hears of the leader from its messages. A member outside the group hears of it
     * only through its own operations: empty until its first {@link #submit} or {@link #query} is
     * answered, then the member that answered, or the leader named by a member that did not lead.
     */
    @Override
    public synchronized Optional<Member> leader() {
        Member m = leaderMember();
        return Optional.ofNullable(m);
    }

    @Override
    public List<Member> members() {
        List<Peer> peers;
        synchronized (this) {
            peers = boot == null ? List.of() : log.peers();
        }
        if (peers.isEmpty()) {
            return service.formedMembers();
        }
        return peers.stream().map(service::current).toList();
    }

    // --- state seen by the service --------------------------------------------------------------

    synchronized boolean isLeader() {
        return role == Role.LEADER && !closed;
    }

    /** The leader as this member knows it, at its current address; null when unknown or this member. */
    synchronized Member leaderMember() {
        if (leader != null) {
            return service.current(leader);
        }
        return leaderHint;
    }

    synchronized void hint(Member member) {
        if (leader == null) {
            leaderHint = member;
        }
    }

    synchronized List<Peer> peers() {
        return boot == null ? List.of() : log.peers();
    }

    String selfId() {
        return self.id();
    }

    /** Why this copy stopped for good after a storage error; null while it works. */
    synchronized String failure() {
        return failure;
    }

    synchronized CpSnapshot.Group observation() {
        var g = status();
        var info = new io.fginc.legio.CpGroupInfo(
                g.name(),
                g.role(),
                g.term(),
                leader == null ? null : g.leader(), // A forwarding hint is not an election result.
                g.members(),
                g.commitIndex(),
                g.appliedIndex(),
                g.snapshotIndex());
        var contact = CpSnapshot.Contact.UNKNOWN;
        if (info.leading() && !closed && commitIndex >= termStartIndex)
            contact = quorumContact(service.now()) ? CpSnapshot.Contact.RECENT : CpSnapshot.Contact.LOST;
        if (contact == CpSnapshot.Contact.RECENT && factory instanceof CpSnapshot.Monitor monitor) {
            return monitor.sample(info, machine);
        }
        return new CpSnapshot.Group(info, contact, -1, List.of());
    }

    synchronized CpGroupInfo status() {
        String r = failure != null
                ? "FAILED"
                : boot == null || (role == Role.FOLLOWER && !contains(log.peers(), self.id())) ? "NONE" : role.name();
        return new CpGroupInfo(
                name,
                r,
                term,
                leaderMember(),
                boot == null
                        ? List.of()
                        : log.peers().stream().map(service::current).toList(),
                commitIndex,
                lastApplied,
                snapshot.index());
    }

    /** For tests: the entries this member holds in memory, after {@link #logBase()}. */
    synchronized List<LogEntry> entries() {
        return log.after(log.snapshotIndex());
    }

    /** For tests: the index after which the log in memory holds its entries; at most {@link #snapshotIndex()}. */
    synchronized long logBase() {
        return log.snapshotIndex();
    }

    /** For tests: the identifier of the formation this member joined; null when none. */
    synchronized String formation() {
        return boot;
    }

    /** The index of the last snapshot of the state machine. */
    synchronized long snapshotIndex() {
        return snapshot.index();
    }

    synchronized long commitIndex() {
        return commitIndex;
    }

    synchronized long lastApplied() {
        return lastApplied;
    }

    synchronized long term() {
        return term;
    }

    synchronized Role role() {
        return role;
    }

    /** For tests: the state machine's snapshot of its current state; null when this member holds none. */
    byte[] stateSnapshot() {
        Supplier<byte[]> encoder;
        synchronized (this) {
            if (machine == null && boot == null) {
                return null;
            }
            encoder = machine().captureSnapshot();
        }
        return encoder.get();
    }

    // --- formation ----------------------------------------------------------------------------

    /**
     * Joins the groups formed with boot {@code id}: {@code initialPeers} are the members of the empty
     * log, empty when this member was not among them.
     */
    void boot(String id, List<Peer> initialPeers) {
        synchronized (this) {
            if (boot != null && !boot.equals(id)) {
                return;
            }
            boot = id;
            if (!initialPeers.isEmpty() && log.snapshotIndex() == 0) {
                log.initialPeers(initialPeers);
            }
            if (electionDeadline == Long.MAX_VALUE) {
                resetElectionTimer(service.now());
            }
        }
    }

    /** Whether this member holds a copy of the group: it is among the group's members. */
    synchronized boolean holdsCopy() {
        return boot != null && contains(log.peers(), self.id());
    }

    /**
     * Whether {@code otherTerm}, from {@code from}, is above {@link #MAX_TERM}: then the message is
     * refused or ignored, and the fault logged.
     */
    private boolean outOfBounds(long otherTerm, String what, Member from) {
        if (otherTerm <= MAX_TERM) {
            return false;
        }
        LOG.log(
                System.Logger.Level.WARNING,
                () -> "CP group " + name + " ignores " + what + " of term " + otherTerm + " from " + from
                        + ": above the highest term " + MAX_TERM);
        return true;
    }

    /**
     * Whether a request for boot {@code id} and Raft id {@code to} is for this member; with {@code
     * adopt}, a member that holds no copy yet joins the groups of {@code id}.
     */
    private boolean accepts(String id, String to, boolean adopt) {
        if (closed || !to.equals(self.id())) {
            return false;
        }
        if (boot == null && adopt) {
            boot = id;
            if (service.keep(id)) {
                later(() -> service.bootAll(id)); // takes the lock of the other groups: never under this one
            }
            resetElectionTimer(service.now());
            LOG.log(System.Logger.Level.INFO, () -> "Joined CP group " + name + " of the CP members " + id);
        }
        return id.equals(boot);
    }

    // --- timers -------------------------------------------------------------------------------

    void tick(long now) {
        synchronized (this) {
            if (boot != null && !closed) {
                try {
                    tickLocked(now);
                } catch (StorageFailure stopped) {
                    // logged once by storageFailed: this copy no longer takes part
                }
            }
        }
        flush();
    }

    private void tickLocked(long now) {
        List<Peer> peers = log.peers();
        if (role == Role.LEADER) {
            for (Progress p : progress.values()) {
                if (p.inflight && now - p.sentAt > 2 * settings.rpcTimeout().toNanos()) {
                    p.inflight = false;
                }
            }
            if (now - lastHeartbeat >= settings.heartbeat().toNanos()) {
                lastHeartbeat = now;
                broadcast(now);
            }
            if (!quorumContact(now)) {
                LOG.log(
                        System.Logger.Level.INFO,
                        () -> "Leader of CP group " + name + " steps down at term " + term
                                + ": no answer from a majority of " + peers);
                becomeFollower(term, now);
            } else if (now - lastReview >= settings.review().toNanos()) {
                lastReview = now;
                later(() -> service.review(this));
            }
            if (role == Role.LEADER) {
                confirmReads(); // answers the watches whose deadline passed
            }
        } else if (contains(peers, self.id()) && now >= electionDeadline) {
            startPreVote(now);
        }
    }

    private boolean quorumContact(long now) {
        List<Peer> peers = log.peers();
        int count = 0;
        for (Peer p : peers) {
            if (p.id().equals(self.id())) {
                count++;
            } else {
                Progress pr = progress.get(p.id());
                if (pr != null && now - pr.lastAck < settings.electionMax().toNanos()) {
                    count++;
                }
            }
        }
        return count >= majority(peers);
    }

    private void resetElectionTimer(long now) {
        long min = settings.electionMin().toNanos();
        long spread = settings.electionMax().toNanos() - min;
        electionDeadline = now + min + service.random(spread);
    }

    // --- elections ----------------------------------------------------------------------------

    private void startPreVote(long now) {
        role = Role.PRE_CANDIDATE;
        leader = null;
        electionRound++;
        votes.clear();
        votes.add(self.id());
        resetElectionTimer(now);
        if (won()) {
            startElection(now);
            return;
        }
        requestVotes(true, Math.addExact(term, 1));
    }

    private void startElection(long now) {
        role = Role.CANDIDATE;
        term = Math.addExact(term, 1);
        votedFor = self.id();
        saveVote();
        leader = null;
        electionRound++;
        votes.clear();
        votes.add(self.id());
        resetElectionTimer(now);
        LOG.log(System.Logger.Level.DEBUG, () -> "CP election at term " + term);
        if (won()) {
            becomeLeader(now);
            return;
        }
        requestVotes(false, term);
    }

    private void requestVotes(boolean preVote, long asTerm) {
        long sentRound = electionRound;
        for (Peer p : log.peers()) {
            if (p.id().equals(self.id())) {
                continue;
            }
            VoteRequest request =
                    new VoteRequest(name, boot, p.id(), self, asTerm, log.lastIndex(), log.lastTerm(), preVote);
            send(p, request, (m, e) -> onVoteResponse(p, sentRound, preVote, m));
        }
    }

    private void onVoteResponse(Peer from, long sentRound, boolean preVote, Message message) {
        synchronized (this) {
            try {
                onVoteResponseLocked(from, sentRound, preVote, message);
            } catch (StorageFailure stopped) {
                // logged once by storageFailed: this copy no longer takes part
            }
        }
        flush();
    }

    private void onVoteResponseLocked(Peer from, long sentRound, boolean preVote, Message message) {
        if (message instanceof VoteResponse r
                && sentRound == electionRound
                && !closed
                && !outOfBounds(r.term(), "a vote answer", from.member())) {
            long now = service.now();
            if (r.term() > term && !r.granted()) {
                becomeFollower(r.term(), now);
            } else if (r.granted()) {
                if (preVote && role == Role.PRE_CANDIDATE) {
                    votes.add(from.id());
                    if (won()) {
                        startElection(now);
                    }
                } else if (!preVote && role == Role.CANDIDATE && r.term() == term) {
                    votes.add(from.id());
                    if (won()) {
                        becomeLeader(now);
                    }
                }
            }
        }
    }

    private boolean won() {
        List<Peer> peers = log.peers();
        int count = 0;
        for (Peer p : peers) {
            if (votes.contains(p.id())) {
                count++;
            }
        }
        return !peers.isEmpty() && count >= majority(peers);
    }

    /** Answers a vote or pre-vote; the term and vote are durable before the answer leaves. */
    VoteResponse onVote(VoteRequest request) {
        VoteResponse response;
        synchronized (this) {
            try {
                response = failure != null ? new VoteResponse(0, false) : vote(request);
            } catch (StorageFailure stopped) {
                response = new VoteResponse(0, false);
            }
        }
        flush();
        return response;
    }

    private VoteResponse vote(VoteRequest req) {
        if (!accepts(req.boot(), req.to(), false)
                || outOfBounds(req.term(), "a vote request", req.candidate().member())) {
            return new VoteResponse(term, false);
        }
        long now = service.now();
        boolean leaderKnown = role == Role.LEADER
                || (heardFromLeader
                        && leader != null
                        && now - lastLeaderContact < settings.electionMin().toNanos());
        boolean upToDate = req.lastTerm() > log.lastTerm()
                || (req.lastTerm() == log.lastTerm() && req.lastIndex() >= log.lastIndex());
        if (req.preVote()) {
            return new VoteResponse(term, req.term() > term && upToDate && !leaderKnown);
        }
        if (req.term() < term || (req.term() > term && leaderKnown)) {
            return new VoteResponse(term, false);
        }
        if (req.term() > term) {
            becomeFollower(req.term(), now);
        }
        boolean grant = (votedFor == null || votedFor.equals(req.candidate().id())) && upToDate;
        if (grant) {
            votedFor = req.candidate().id();
            saveVote();
            resetElectionTimer(now);
        }
        return new VoteResponse(term, grant);
    }

    private void becomeFollower(long newTerm, long now) {
        boolean wasLeader = role == Role.LEADER;
        if (newTerm > term) {
            term = newTerm;
            votedFor = null;
            leader = null;
            saveVote();
        }
        role = Role.FOLLOWER;
        if (wasLeader) {
            leader = null;
            progress.clear();
            failAll("the leader of CP group " + name + " stepped down");
        }
        resetElectionTimer(now);
    }

    private void becomeLeader(long now) {
        role = Role.LEADER;
        leader = self;
        heardFromLeader = false;
        progress.clear();
        for (Peer p : log.peers()) {
            if (!p.id().equals(self.id())) {
                progress.put(p.id(), new Progress(p, log.lastIndex() + 1, now));
            }
        }
        lastHeartbeat = now;
        lastReview = now;
        timeBase = log.lastIndex() == 0 ? service.millis() : log.lastTime();
        timeBaseNanos = now;
        termStartIndex = appendLocal(LogEntry.NOOP, EMPTY);
        LOG.log(
                System.Logger.Level.INFO,
                () -> "Leader of CP group " + name + " at term " + term + " ("
                        + log.peers().size() + " CP members)");
        broadcast(now);
        advanceCommit();
    }

    // --- replication (leader) ------------------------------------------------------------------

    /**
     * Appends an entry of this leader's term to the log; a writer task makes it durable with the
     * entries appended meanwhile (one sync for all), and the leader counts it only then.
     */
    private long appendLocal(byte kind, byte[] data) {
        if (failure != null) {
            throw new StorageFailure(failure);
        }
        LogEntry entry = new LogEntry(term, logTime(), kind, data);
        long index = log.lastIndex() + 1;
        log.append(entry);
        toWrite(new Appended(index, List.of(entry)));
        startWriter();
        if (kind == LogEntry.CONFIG) {
            followPeers(service.now());
        }
        return index;
    }

    /**
     * The time of the next entry, in milliseconds: the time of the log when this member became
     * leader, plus the time its monotonic clock counted since. A wall clock set ahead or back (by
     * hand, by NTP) changes nothing: the time of the log never jumps, and every second a leader
     * leads counts once. The time between two leaders (an election) does not count.
     */
    private long logTime() {
        return Math.max(log.lastTime(), timeBase + (service.now() - timeBaseNanos) / 1_000_000);
    }

    // --- writes of the log -------------------------------------------------------------------------

    /** Queues {@code write}, made to the log in memory, for the storage. Under the monitor. */
    private void toWrite(LogWrite write) {
        if (write instanceof Truncated t) {
            dropped(t.index());
        }
        if (storage.onDisk()) {
            unwritten.add(write);
        }
    }

    /** The log no longer holds the entries from {@code index} on, whatever the storage holds. */
    private void dropped(long index) {
        written = Math.min(written, index - 1);
        droppedSince = Math.min(droppedSince, index);
    }

    /** Starts a writer task unless one runs. Under the monitor. */
    private void startWriter() {
        if (!writing && !unwritten.isEmpty()) {
            writing = true;
            later(() -> service.execute("cp-log", this::writeAll));
        }
    }

    /** The writer task: writes batches until nothing is queued. */
    private void writeAll() {
        while (true) {
            if (!writeBatch()) {
                synchronized (this) {
                    if (unwritten.isEmpty()) {
                        writing = false;
                        return;
                    }
                }
            }
            flush();
        }
    }

    /** Writes what is queued now, durably and in log order; returns once it did. */
    private void writeQueued() {
        while (writeBatch()) {
            flush();
        }
    }

    /**
     * Takes every queued write and gives it to the storage, outside the monitor: the appends of
     * all the commands that came meanwhile go to disk with one sync (group commit). Then counts
     * them as written, which may commit them. Whether there was anything to write.
     */
    private boolean writeBatch() {
        synchronized (writer) {
            List<LogWrite> batch;
            long last;
            synchronized (this) {
                if (unwritten.isEmpty()) {
                    return false;
                }
                if (failure != null || closed) {
                    unwritten.clear();
                    return false;
                }
                batch = unwritten;
                unwritten = new ArrayList<>();
                last = log.lastIndex();
                droppedSince = Long.MAX_VALUE;
            }
            IOException error = null;
            try {
                write(batch);
            } catch (IOException e) {
                error = e;
            }
            synchronized (this) {
                if (error != null) {
                    storageFailed("Cannot write the Raft log of CP group " + name, error);
                } else if (!closed) {
                    written = Math.min(last, droppedSince - 1);
                    advanceCommit();
                }
            }
            return true;
        }
    }

    /** Gives {@code batch} to the storage, contiguous appends as one. */
    private void write(List<LogWrite> batch) throws IOException {
        List<LogEntry> run = new ArrayList<>();
        long first = 0;
        for (LogWrite w : batch) {
            if (w instanceof Appended a && !run.isEmpty() && a.first() == first + run.size()) {
                run.addAll(a.entries());
                continue;
            }
            if (!run.isEmpty()) {
                storage.append(first, run);
                run = new ArrayList<>();
            }
            switch (w) {
                case Appended a -> {
                    first = a.first();
                    run.addAll(a.entries());
                }
                case Truncated t -> storage.truncate(t.index());
                case Snapshotted s -> storage.saveSnapshot(s.snapshot(), s.kept());
            }
        }
        if (!run.isEmpty()) {
            storage.append(first, run);
        }
    }

    /** Tracks the followers of the current configuration. */
    private void followPeers(long now) {
        List<Peer> peers = log.peers();
        Set<String> ids = new HashSet<>();
        for (Peer p : peers) {
            ids.add(p.id());
            if (!p.id().equals(self.id()) && !progress.containsKey(p.id())) {
                progress.put(p.id(), new Progress(p, log.lastIndex() + 1, now));
            }
        }
        progress.keySet().retainAll(ids);
    }

    private void broadcast(long now) {
        for (Progress p : List.copyOf(progress.values())) {
            sendAppend(p, now);
        }
    }

    private void sendAppend(Progress p, long now) {
        if (p.inflight || role != Role.LEADER) {
            return;
        }
        if (p.next <= log.snapshotIndex()) {
            sendSnapshot(p, now);
            return;
        }
        p.sending = null; // caught up by entries: no snapshot to send any more
        long prev = p.next - 1;
        AppendRequest request = new AppendRequest(
                name,
                boot,
                p.peer.id(),
                self,
                term,
                prev,
                log.termAt(prev),
                log.slice(p.next, settings.batchBytes()),
                commitIndex,
                round);
        p.inflight = true;
        p.sentAt = now;
        p.sentRound = round;
        long sentTerm = term;
        String id = p.peer.id();
        send(p.peer, request, (m, e) -> onAppendResponse(id, sentTerm, request, m));
    }

    private void onAppendResponse(String id, long sentTerm, AppendRequest request, Message message) {
        synchronized (this) {
            Progress p = progress.get(id);
            if (p != null && sentTerm == term) {
                p.inflight = false;
            }
            if (p != null && role == Role.LEADER && sentTerm == term && !closed) {
                try {
                    handleAppendResponse(p, request, message);
                } catch (StorageFailure stopped) {
                    // logged once by storageFailed: this copy no longer takes part
                }
            }
        }
        flush();
    }

    private void handleAppendResponse(Progress p, AppendRequest request, Message message) {
        long now = service.now();
        if (!(message instanceof AppendResponse r) || outOfBounds(r.term(), "an append answer", p.peer.member())) {
            return;
        }
        if (r.term() > term) {
            becomeFollower(r.term(), now);
            return;
        }
        if (r.index() == RaftMessages.REFUSED) {
            return;
        }
        p.lastAck = now;
        p.ackedRound = Math.max(p.ackedRound, r.round());
        if (r.success()) {
            p.match = Math.max(p.match, r.index());
            p.next = Math.max(p.next, p.match + 1);
            advanceCommit();
        } else {
            p.next = Math.max(p.match + 1, Math.min(r.index(), request.prevIndex()));
            p.next = Math.max(1, p.next);
        }
        confirmReads();
        if (role == Role.LEADER && (p.next <= log.lastIndex() || p.sentRound < round || !r.success())) {
            sendAppend(p, now);
        }
    }

    /**
     * Sends the follower the next chunk of a snapshot. A transfer goes on with the snapshot it began
     * with, even once a newer one is taken, so that it ends however often the leader takes one: the
     * log keeps the entries after it meanwhile ({@link #publishSnapshot}).
     */
    private void sendSnapshot(Progress p, long now) {
        if (p.sending == null) {
            p.sending = snapshot;
            p.snapshotOffset = 0;
        }
        RaftStorage.Snapshot sent = p.sending;
        byte[] data = sent.data();
        int offset = (int) Math.min(p.snapshotOffset, data.length);
        int length = Math.min(settings.chunkBytes(), data.length - offset);
        boolean done = offset + length >= data.length;
        SnapshotRequest request = new SnapshotRequest(
                name,
                boot,
                p.peer.id(),
                self,
                term,
                sent.index(),
                sent.term(),
                sent.time(),
                sent.peers(),
                offset,
                Arrays.copyOfRange(data, offset, offset + length),
                done);
        p.inflight = true;
        p.sentAt = now;
        long sentTerm = term;
        String id = p.peer.id();
        send(p.peer, request, (m, e) -> onSnapshotResponse(id, sentTerm, request, m));
    }

    private void onSnapshotResponse(String id, long sentTerm, SnapshotRequest request, Message message) {
        synchronized (this) {
            try {
                snapshotAnswered(id, sentTerm, request, message);
            } catch (StorageFailure stopped) {
                // logged once by storageFailed: this copy no longer takes part
            }
        }
        flush();
    }

    private void snapshotAnswered(String id, long sentTerm, SnapshotRequest request, Message message) {
        Progress p = progress.get(id);
        if (p != null && sentTerm == term) {
            p.inflight = false;
        }
        if (p != null
                && role == Role.LEADER
                && sentTerm == term
                && !closed
                && message instanceof SnapshotResponse r
                && !outOfBounds(r.term(), "a snapshot answer", p.peer.member())) {
            long now = service.now();
            if (r.term() > term) {
                becomeFollower(r.term(), now);
            } else if (r.index() != RaftMessages.REFUSED) {
                p.lastAck = now;
                long end = request.offset() + request.chunk().length;
                if (request.done() && r.index() >= end) {
                    p.match = Math.max(p.match, request.lastIndex());
                    p.next = p.match + 1;
                    p.sending = null;
                    advanceCommit();
                } else {
                    p.snapshotOffset = r.index();
                }
                sendAppend(p, now);
            }
        }
    }

    /** Commits the highest index of this leader's term that a majority holds. */
    private void advanceCommit() {
        if (role != Role.LEADER) {
            return;
        }
        List<Peer> peers = log.peers();
        if (peers.isEmpty()) {
            return;
        }
        long[] matches = new long[peers.size()];
        for (int i = 0; i < peers.size(); i++) {
            Peer p = peers.get(i);
            if (p.id().equals(self.id())) {
                // a leader counts what its disk holds, not what it sent
                matches[i] = storage.onDisk() ? written : log.lastIndex();
            } else {
                Progress pr = progress.get(p.id());
                matches[i] = pr == null ? 0 : pr.match;
            }
        }
        Arrays.sort(matches);
        long n = matches[matches.length - majority(peers)];
        if (n > commitIndex && log.termAt(n) == term) {
            commitIndex = n;
            apply();
        }
    }

    // --- replication (follower) ----------------------------------------------------------------

    AppendResponse onAppend(AppendRequest request) {
        AppendResponse response;
        synchronized (this) {
            try {
                response = failure != null
                        ? appendResponse(0, false, RaftMessages.REFUSED, request.round())
                        : append(request);
            } catch (StorageFailure stopped) {
                response = appendResponse(0, false, RaftMessages.REFUSED, request.round());
            }
        }
        flush();
        writeQueued(); // acknowledged entries are durable
        synchronized (this) {
            if (failure != null) {
                response = appendResponse(0, false, RaftMessages.REFUSED, request.round());
            }
        }
        return response;
    }

    private AppendResponse append(AppendRequest req) {
        if (outOfBounds(req.term(), "an append request", req.leader().member())
                || !accepts(req.boot(), req.to(), true)) {
            return appendResponse(term, false, RaftMessages.REFUSED, req.round());
        }
        if (req.term() < term) {
            return appendResponse(term, false, 0, req.round());
        }
        long now = service.now();
        followLeader(req.term(), req.leader(), now);
        if (req.prevIndex() > log.lastIndex()) {
            return appendResponse(term, false, log.lastIndex() + 1, req.round());
        }
        if (req.prevIndex() >= log.snapshotIndex() && log.termAt(req.prevIndex()) != req.prevTerm()) {
            long conflict = log.termAt(req.prevIndex());
            long hint = req.prevIndex();
            while (hint - 1 > log.snapshotIndex() && hint - 1 > commitIndex && log.termAt(hint - 1) == conflict) {
                hint--;
            }
            return appendResponse(term, false, Math.max(hint, commitIndex + 1), req.round());
        }
        String unreadable = unreadableConfig(req.entries());
        if (unreadable != null) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "CP group " + name + " refuses entries from " + req.leader() + ": " + unreadable);
            return appendResponse(term, false, RaftMessages.REFUSED, req.round());
        }
        long index = req.prevIndex();
        long first = -1;
        List<LogEntry> fresh = new ArrayList<>();
        for (LogEntry e : req.entries()) {
            index++;
            if (index <= log.snapshotIndex()) {
                continue;
            }
            if (first < 0) {
                if (index <= log.lastIndex()) {
                    if (log.termAt(index) == e.term()) {
                        continue;
                    }
                    if (index <= commitIndex) {
                        throw new IllegalStateException("CP group " + name + ": leader " + req.leader()
                                + " conflicts with committed entry " + index);
                    }
                    toWrite(new Truncated(index));
                    log.truncateFrom(index);
                }
                first = index;
            }
            fresh.add(e);
        }
        if (!fresh.isEmpty()) {
            fresh.forEach(log::append);
            toWrite(new Appended(first, List.copyOf(fresh)));
        }
        long match = req.prevIndex() + req.entries().size();
        long committed = Math.min(req.leaderCommit(), match);
        if (committed > commitIndex) {
            commitIndex = committed;
            apply();
        }
        return appendResponse(term, true, match, req.round());
    }

    /**
     * Why one of {@code entries} is a configuration entry whose peers cannot be read; null when none
     * is. Checked before the log changes: the request is refused whole, so the log in memory and the
     * one on disk stay alike.
     */
    private static String unreadableConfig(List<LogEntry> entries) {
        for (LogEntry e : entries) {
            if (e.kind() == LogEntry.CONFIG) {
                try {
                    e.peers();
                } catch (RuntimeException ex) {
                    return "a configuration entry that cannot be read (" + ex.getMessage() + ")";
                }
            }
        }
        return null;
    }

    private AppendResponse appendResponse(long term, boolean success, long index, long round) {
        return new AppendResponse(term, success, index, round);
    }

    /** A request of the leader of {@code leaderTerm} arrived: follow it. */
    private void followLeader(long leaderTerm, Peer from, long now) {
        if (leaderTerm > term || role != Role.FOLLOWER) {
            becomeFollower(leaderTerm, now);
        }
        leader = from;
        leaderHint = null;
        heardFromLeader = true;
        lastLeaderContact = now;
        resetElectionTimer(now);
    }

    SnapshotResponse onSnapshot(SnapshotRequest request) {
        SnapshotResponse response;
        synchronized (this) {
            try {
                response = failure != null ? new SnapshotResponse(0, RaftMessages.REFUSED) : installSnapshot(request);
            } catch (StorageFailure stopped) {
                response = new SnapshotResponse(0, RaftMessages.REFUSED);
            }
        }
        flush();
        writeQueued();
        synchronized (this) {
            if (failure != null) {
                response = new SnapshotResponse(0, RaftMessages.REFUSED);
            }
        }
        return response;
    }

    private SnapshotResponse installSnapshot(SnapshotRequest req) {
        if (outOfBounds(req.term(), "a snapshot request", req.leader().member())
                || !accepts(req.boot(), req.to(), true)) {
            return new SnapshotResponse(term, RaftMessages.REFUSED);
        }
        if (req.term() < term) {
            return new SnapshotResponse(term, 0);
        }
        long now = service.now();
        followLeader(req.term(), req.leader(), now);
        long end = req.offset() + req.chunk().length;
        if (req.lastIndex() <= lastApplied) {
            return new SnapshotResponse(term, end);
        }
        if (req.offset() == 0) {
            incoming = new Incoming(req.lastIndex(), req.lastTerm(), new ByteArrayOutputStream());
        } else if (incoming == null
                || incoming.index() != req.lastIndex()
                || incoming.bytes().size() != req.offset()) {
            return new SnapshotResponse(term, 0);
        }
        if (end > MAX_SNAPSHOT_BYTES) {
            incoming = null;
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "CP group " + name + " refuses a snapshot larger than " + MAX_SNAPSHOT_BYTES + " bytes from "
                            + req.leader());
            return new SnapshotResponse(term, RaftMessages.REFUSED);
        }
        incoming.bytes().writeBytes(req.chunk());
        if (!req.done()) {
            return new SnapshotResponse(term, end);
        }
        byte[] data = incoming.bytes().toByteArray();
        incoming = null;
        StateMachine fresh = factory.get();
        try {
            fresh.restore(data);
        } catch (RuntimeException e) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "CP group " + name + " refuses an unreadable snapshot of index " + req.lastIndex() + " from "
                            + req.leader() + ": " + e);
            return new SnapshotResponse(term, RaftMessages.REFUSED);
        }
        machine = fresh;
        List<LogEntry> kept = log.termAt(req.lastIndex()) == req.lastTerm() ? log.after(req.lastIndex()) : List.of();
        if (kept.isEmpty() && log.lastIndex() > req.lastIndex()) {
            dropped(req.lastIndex() + 1); // the log after the snapshot is replaced by none
        }
        toWrite(new Snapshotted(
                new RaftStorage.Snapshot(req.lastIndex(), req.lastTerm(), req.lastTime(), req.peers(), data), kept));
        log.compact(req.lastIndex(), req.lastTerm(), req.lastTime(), req.peers());
        snapshot = new RaftStorage.Snapshot(req.lastIndex(), req.lastTerm(), req.lastTime(), req.peers(), data);
        lastApplied = req.lastIndex();
        appliedBytes = 0;
        commitIndex = Math.max(commitIndex, req.lastIndex());
        LOG.log(
                System.Logger.Level.INFO,
                () -> "CP group " + name + " installed the snapshot of index " + req.lastIndex() + " (" + data.length
                        + " bytes) from " + req.leader());
        apply();
        return new SnapshotResponse(term, end);
    }

    // --- applying -----------------------------------------------------------------------------

    private StateMachine machine() {
        if (machine == null) {
            machine = factory.get();
        }
        return machine;
    }

    private void apply() {
        while (lastApplied < commitIndex) {
            long index = lastApplied + 1;
            LogEntry e = log.get(index);
            byte[] result = EMPTY;
            Rejected rejected = null;
            if (e.kind() == LogEntry.COMMAND) {
                rejected = check(e.data(), index);
            }
            if (e.kind() == LogEntry.COMMAND && rejected == null) {
                try {
                    result = machine().apply(index, e.time(), e.data());
                } catch (RuntimeException ex) {
                    rejected = failed(index, ex);
                }
                if (result == null) {
                    result = EMPTY;
                }
            }
            lastApplied = index;
            appliedBytes += e.size();
            Pending p = pending.remove(index);
            if (p != null) {
                if (p.term() == e.term() && rejected != null) {
                    Rejected why = rejected;
                    later(() -> p.future().completeExceptionally(why));
                } else if (p.term() == e.term()) {
                    byte[] answer = result;
                    later(() -> p.future().complete(answer));
                } else {
                    later(() ->
                            p.future().completeExceptionally(new NotLeader("entry replaced by another leader", false)));
                }
            }
            if (e.kind() == LogEntry.CONFIG
                    && role == Role.LEADER
                    && index == log.configIndex()
                    && !contains(log.peers(), self.id())) {
                LOG.log(
                        System.Logger.Level.INFO,
                        () -> "Leader of CP group " + name + " steps down: it is no longer a CP member");
                becomeFollower(term, service.now());
            }
        }
        maybeSnapshot();
        confirmReads();
    }

    /**
     * Checks a committed command before it applies; null when the machine accepts it. The leader
     * checks before appending, so a refused entry only comes from a faulty or forged leader: every copy skips it the same way, so they still agree, and its
     * submitter gets the refusal.
     */
    private Rejected check(byte[] command, long index) {
        try {
            machine().check(command);
            return null;
        } catch (RuntimeException ex) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "CP group " + name + " skips entry " + index + ", not a command of its state machine: " + ex);
            return new Rejected("CP group " + name + " refused the command: " + ex.getMessage());
        }
    }

    /**
     * The answer to a command whose {@link StateMachine#apply} threw: a bug of the state machine,
     * logged, and met the same way on every copy, which apply the same commands to the same state.
     * The group goes on with the next entry: its submitter gets the failure, and whatever the
     * command changed before it threw stays, the same everywhere.
     */
    private Rejected failed(long index, RuntimeException ex) {
        LOG.log(
                System.Logger.Level.ERROR,
                "The state machine of CP group " + name + " failed on entry " + index
                        + "; the command is answered with the failure and the group goes on",
                ex);
        return new Rejected("CP group " + name + " failed to apply the command: " + ex);
    }

    private int snapshotLogBytes() {
        return Math.max(MIN_SNAPSHOT_LOG_BYTES, snapshot.data().length);
    }

    /**
     * Freeze one applied state under the monitor, then encode it on the scheduler. The log
     * retains entries arriving during encoding and storage. If another threshold passes, take
     * just the latest state when this one finishes, even if no more entries arrive.
     */
    private void maybeSnapshot() {
        if (closed
                || snapshotting
                || (appliedBytes < snapshotLogBytes() && lastApplied - snapshot.index() < settings.snapshotEntries())) {
            return;
        }
        long index = lastApplied;
        long bytes = appliedBytes;
        Supplier<byte[]> encoder;
        try {
            encoder = Objects.requireNonNull(machine().captureSnapshot());
        } catch (RuntimeException e) {
            snapshotFailed(index, e);
            return;
        }
        snapshotting = true;
        later(() -> {
            try {
                service.execute("cp-snapshot", () -> encodeSnapshot(index, bytes, encoder));
            } catch (RuntimeException e) {
                finishSnapshot(index, e);
            }
        });
    }

    private void encodeSnapshot(long index, long bytes, Supplier<byte[]> encoder) {
        synchronized (this) {
            if (closed) {
                snapshotting = false;
                return;
            }
        }
        byte[] data;
        try {
            data = Objects.requireNonNull(encoder.get());
        } catch (RuntimeException e) {
            finishSnapshot(index, e);
            return;
        }
        boolean persist = false;
        synchronized (this) {
            // Even across terms the committed prefix cannot change. An installed snapshot
            // supersedes this one; otherwise read the current suffix, which may have changed.
            if (!closed && index > snapshot.index()) {
                appliedBytes -= bytes; // preserve entries applied while encoding
                publishSnapshot(index, data);
                persist = storage.onDisk();
            }
        }
        if (persist) {
            // The same ordered writer as appends. This batch or an earlier writer takes the
            // snapshot before we allow another capture, so slow storage cannot queue images.
            writeBatch();
        }
        finishSnapshot(index, null);
    }

    /** Keep the previous snapshot and log on failure. Never retry the same failing state in a loop. */
    private void finishSnapshot(long index, RuntimeException error) {
        if (error != null) {
            snapshotFailed(index, error);
        }
        synchronized (this) {
            snapshotting = false;
            if (lastApplied > index) {
                maybeSnapshot();
            }
        }
        flush();
    }

    private void snapshotFailed(long index, RuntimeException e) {
        LOG.log(System.Logger.Level.ERROR, "CP group " + name + " could not take a snapshot at index " + index, e);
    }

    /**
     * The storage keeps the snapshot and the entries after it. In memory keep one window of
     * entries before it, and on the leader those after a snapshot it is still sending to a
     * follower that answers: a follower a little behind catches up by entries, and a transfer
     * begun ends, instead of starting over with each new snapshot.
     */
    private void publishSnapshot(long index, byte[] data) {
        LogEntry last = log.get(index);
        List<Peer> peers = log.peersAt(index);
        snapshot = new RaftStorage.Snapshot(index, last.term(), last.time(), peers, data);
        if (storage.onDisk()) {
            toWrite(new Snapshotted(snapshot, log.after(index)));
        }
        long keep = log.retainedBase(index, settings.snapshotEntries(), snapshotLogBytes());
        if (role == Role.LEADER) {
            long now = service.now();
            for (Progress p : progress.values()) {
                if (p.sending != null
                        && now - p.lastAck < settings.electionMax().toNanos()) {
                    keep = Math.min(keep, p.sending.index());
                }
            }
        }
        if (keep > log.snapshotIndex()) {
            LogEntry base = log.get(keep);
            log.compact(keep, base.term(), base.time(), log.peersAt(keep));
        }
        LOG.log(System.Logger.Level.DEBUG, () -> "CP snapshot at index " + index);
    }

    // --- operations on the leader --------------------------------------------------------------

    /** Appends {@code command} if this member leads; the future completes once it is applied. */
    CompletableFuture<byte[]> submitLocal(byte[] command) {
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        synchronized (this) {
            if (role != Role.LEADER || closed) {
                future.completeExceptionally(new NotLeader("not the leader of CP group " + name, false));
            } else if (refuse(command, future)) {
                // refused before the log: nothing appended
            } else {
                try {
                    long index = appendLocal(LogEntry.COMMAND, command);
                    pending.put(index, new Pending(term, future));
                    broadcast(service.now());
                    advanceCommit();
                } catch (StorageFailure stopped) {
                    future.completeExceptionally(new NotLeader(stopped.getMessage(), true));
                }
            }
        }
        flush();
        return future;
    }

    /** Refuses {@code command} through {@code future} when the machine does not accept it; returns whether it did. */
    private boolean refuse(byte[] command, CompletableFuture<byte[]> future) {
        try {
            machine().check(command);
            return false;
        } catch (RuntimeException ex) {
            future.completeExceptionally(new Rejected("CP group " + name + " refused the command: " + ex.getMessage()));
            return true;
        }
    }

    /** Answers {@code query} once the leadership is confirmed and the read index applied. */
    CompletableFuture<byte[]> queryLocal(byte[] query) {
        return readLocal(query, false, Duration.ZERO);
    }

    /**
     * Answers {@code query} by {@link StateMachine#watch}, as {@link #queryLocal} does, once the
     * state machine has an answer, or with an empty answer when it has none within {@code wait}.
     */
    CompletableFuture<byte[]> watchLocal(byte[] query, Duration wait) {
        return readLocal(query, true, wait);
    }

    private CompletableFuture<byte[]> readLocal(byte[] query, boolean watch, Duration wait) {
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        synchronized (this) {
            if (role != Role.LEADER || closed) {
                future.completeExceptionally(new NotLeader("not the leader of CP group " + name, false));
            } else {
                round++;
                long now = service.now();
                reads.add(new Read(
                        Math.max(commitIndex, termStartIndex), round, query, future, watch, now + wait.toNanos()));
                broadcast(service.now());
                confirmReads();
            }
        }
        flush();
        return future;
    }

    private void confirmReads() {
        if (reads.isEmpty() || role != Role.LEADER) {
            return;
        }
        List<Peer> peers = log.peers();
        Iterator<Read> it = reads.iterator();
        while (it.hasNext()) {
            Read read = it.next();
            if (!read.confirmed) {
                int count = 0;
                for (Peer p : peers) {
                    if (p.id().equals(self.id())) {
                        count++;
                    } else {
                        Progress pr = progress.get(p.id());
                        if (pr != null && pr.ackedRound >= read.round) {
                            count++;
                        }
                    }
                }
                read.confirmed = count >= majority(peers);
            }
            if (read.confirmed && lastApplied >= read.index) {
                boolean waiting = read.watch && service.now() - read.deadline < 0;
                if (waiting && read.watched == lastApplied) {
                    continue; // nothing applied since the state machine had no answer
                }
                byte[] answer;
                try {
                    answer =
                            read.watch ? machine().watch(read.query) : machine().query(read.query);
                } catch (RuntimeException ex) {
                    it.remove();
                    Rejected rejected = new Rejected("CP group " + name + " refused the query: " + ex.getMessage());
                    later(() -> read.future.completeExceptionally(rejected));
                    continue;
                }
                if (answer == null && waiting) {
                    read.watched = lastApplied; // asked again after the next entries, or answered empty at its deadline
                    continue;
                }
                it.remove();
                byte[] result = answer == null ? EMPTY : answer;
                later(() -> read.future.complete(result));
            }
        }
    }

    /** Whether the leader may propose a configuration: its term started, no change in flight. */
    synchronized boolean canChangeMembers() {
        return role == Role.LEADER && commitIndex >= termStartIndex && log.configIndex() <= commitIndex;
    }

    /** Appends a configuration entry replacing {@code expected} by {@code next}, one member apart. */
    void changeMembers(List<Peer> expected, List<Peer> next) {
        synchronized (this) {
            if (canChangeMembers() && log.peers().equals(expected)) {
                try {
                    appendLocal(LogEntry.CONFIG, LogEntry.config(term, 0, next).data());
                    LOG.log(
                            System.Logger.Level.INFO,
                            () -> "CP group " + name + " changes its CP members from " + expected + " to " + next);
                    broadcast(service.now());
                    advanceCommit();
                } catch (StorageFailure stopped) {
                    // logged once by storageFailed: this copy no longer takes part
                }
            }
        }
        flush();
    }

    private void failAll(String why) {
        for (Pending p : pending.values()) {
            later(() -> p.future().completeExceptionally(new NotLeader(why, true)));
        }
        pending.clear();
        for (Read r : reads) {
            later(() -> r.future.completeExceptionally(new NotLeader(why, false)));
        }
        reads.clear();
    }

    void close() {
        synchronized (this) {
            closed = true;
            failAll("the member stopped");
            storage.close();
        }
        flush();
    }

    // --- helpers ------------------------------------------------------------------------------

    /**
     * Stops this copy for good after a storage error: what is on its disk may now differ from what
     * it holds in memory (a term raised but not kept, entries acknowledged by nobody), so it no
     * longer votes, acknowledges, leads or applies; its pending operations fail and it answers
     * requests as a member that holds no copy. Restart the member once its disk is sound.
     */
    private StorageFailure storageFailed(String what, IOException e) {
        if (failure == null) {
            failure = what + ": " + e.getMessage();
            closed = true;
            role = Role.FOLLOWER;
            leader = null;
            votes.clear();
            incoming = null;
            electionDeadline = Long.MAX_VALUE;
            LOG.log(
                    System.Logger.Level.ERROR,
                    "CP group " + name + " stops on this member for good: " + failure
                            + ". It no longer votes, acknowledges or leads; restart the member once its disk is sound",
                    e);
            failAll("the storage of CP group " + name + " failed on this member");
        }
        return new StorageFailure(failure);
    }

    private void saveVote() {
        try {
            storage.saveVote(term, votedFor);
        } catch (IOException e) {
            throw storageFailed("Cannot write the Raft vote of CP group " + name, e);
        }
    }

    private void send(Peer to, Message message, java.util.function.BiConsumer<Message, Throwable> answer) {
        later(() -> service.send(to, message).whenComplete(answer));
    }

    private void later(Runnable action) {
        outbox.add(action);
    }

    private void flush() {
        List<Runnable> todo;
        synchronized (this) {
            if (outbox.isEmpty()) {
                return;
            }
            todo = outbox;
            outbox = new ArrayList<>();
        }
        for (Runnable action : todo) {
            action.run();
        }
    }

    static int majority(List<Peer> peers) {
        return peers.size() / 2 + 1;
    }

    static boolean contains(List<Peer> peers, String id) {
        for (Peer p : peers) {
            if (p.id().equals(id)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String toString() {
        return "RaftNode[" + name + " on " + self + "]";
    }
}
