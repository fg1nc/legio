package io.fginc.legio.internal.partition;

import io.fginc.legio.Member;
import io.fginc.legio.Topology;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.Loss;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.PersistenceAttribute;
import io.fginc.legio.internal.cluster.PersistenceAttribute.Recovering;
import io.fginc.legio.internal.cluster.PersistenceAttribute.Running;
import io.fginc.legio.internal.cluster.PersistenceAttribute.State;
import io.fginc.legio.spi.MapJournal;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * How a member that keeps persistent maps comes back after its whole cluster stopped, or alone.
 *
 * <p><b>Baseline.</b> While it runs, the member writes next to its journals the data members placed
 * in its partition table ({@link MapJournal#writeBaseline}): a member that left
 * gracefully leaves it at once, one that died after {@link #DEAD_GRACE} (its copies are rebuilt on the
 * others by then), so that the last members of a cluster that dies at once still remember each
 * other.
 *
 * <p><b>Recovering.</b> A member starts {@code recovering}: it publishes when it was last alive
 * ({@link PersistenceAttribute}), it is placed in no partition table, its recovered copies stay where
 * they are. It turns {@code running}, and takes its place, when
 *
 * <ul>
 *   <li>a serving member answers a sync from this process: it joins a running cluster. It keeps its copies
 *       only when that cluster has not run without it longer than {@code tombstoneTtl}, during
 *       which the others may have forgotten deletions; otherwise it rejects them and catches up;</li>
 *   <li>every member of its baseline is in the view: the cluster restarts whole. Each rejects its
 *       copies if it was last alive more than {@code tombstoneTtl} before the most recent of them;</li>
 *   <li>{@code persistenceRecoveryTimeout} passed since it started: some members of its baseline did
 *       not come back.</li>
 * </ul>
 *
 * <p><b>Rejected copies.</b> The member deletes the copies it rejects only when members it ran with went on
 * without interruption and hold every partition ({@link #heldByOthers}). Otherwise it may be the last
 * that was alive, and have confirmed writes alone: it does not serve its copies, which could undo removals, but
 * sets them aside ({@link MapJournal#setAside}) for an operator and says where.
 *
 * <p><b>Blank members.</b> A member without baseline nor data serves at once: nothing tells it that
 * others hold data. It publishes since when ({@code founded}). A member with data does not take it
 * for a running cluster unless it already served for {@code persistenceRecoveryTimeout}: it waits
 * for its baseline. The blank member then stops serving the persistent maps, until one of the
 * others serves them.
 *
 * <p><b>Serving.</b> Persistent maps are served once every member of the baseline runs, so that
 * each primary pulled the copies of all of them first; or once the timeout passed. The other maps are
 * served as soon as members run.
 *
 * <p><b>Lost partitions.</b> When it opens the persistent maps, a member looks for the partitions
 * whose copies were all on members that did not come back, or came back without data. It publishes these
 * {@linkplain Loss losses}; every member takes over those of the members that serve, before it serves
 * itself, and writes them next to its baseline. All refuse these partitions until a holder comes
 * back with its data ({@link #returned}), or an operator accepts the loss: they are then served empty.
 *
 * <p>Guarded by the {@link PartitionService} that owns it; {@link #allows} may be called without it.
 */
public final class Restart {

    private static final System.Logger LOG = System.getLogger(Restart.class.getName());

    /** How long a member that died stays in the baseline. */
    static final Duration DEAD_GRACE = Duration.ofMinutes(1);

    /** A member of the baseline, with the topology that placed it. */
    record Entry(Member member, Topology topology) {}

    private final MapJournal journal;
    private final Predicate<String> persistent;
    private final Member self;
    private final int partitionCount;
    private final int backupCount;
    private final long tombstoneTtl;
    private final long lastAlive;
    private final long startedAt;
    private final long timeout;
    private final LongSupplier millis;
    /** Whether this member recovered entries: without, it has nothing to keep or discard. */
    private final boolean hasData;

    /** The baseline as it was written before this start: the members that held the copies. */
    private final List<Entry> restored;

    private List<Entry> baseline;
    private boolean running;
    private long runningSince;
    private boolean timedOut;
    /** When the persistent maps served here started empty; 0 when they come from a disk. */
    private long founded;
    /** Whether this blank member waits for members that hold data. */
    private boolean yielding;

    private volatile boolean open;
    private volatile long openedAt;
    /** The losses this member knows, by {@link Loss#key}. */
    private final Map<String, Loss> losses = new TreeMap<>();
    /** The partitions of {@link #losses}. */
    private volatile Set<Integer> lost = Set.of();
    /** Keys of the losses this member knew before this start: it does not hold these copies. */
    private final Set<String> missed;
    /** Keys of the losses that ended here: a member that has not seen it yet may still publish them. */
    private final Set<String> ended = new HashSet<>();
    /** When the copies recovered here started empty, as written before this start; 0 when they did not. */
    private final long recoveredFounded;
    /** Maps that started empty after this date are not those recovered here, whatever the skew of the clocks. */
    private final long held;
    /** The lines last written next to the journals. */
    private List<String> written;

    private final Map<String, State> states = new HashMap<>();
    private final Map<String, MemberState> memberStates = new HashMap<>();
    private final Set<String> accepted = new HashSet<>();
    private final Map<String, Long> absentSince = new HashMap<>();

    /**
     * @param lastAlive when this member was last alive before this start ({@link MapJournal#lastAlive})
     * @param hasData   whether it recovered entries
     * @param millis    the member's clock; its start is now
     */
    public Restart(
            MapJournal journal,
            Predicate<String> persistent,
            Member self,
            int partitionCount,
            int backupCount,
            Duration tombstoneTtl,
            Duration timeout,
            long lastAlive,
            boolean hasData,
            LongSupplier millis) {
        this.journal = journal;
        this.persistent = persistent;
        this.self = self;
        this.partitionCount = partitionCount;
        this.backupCount = backupCount;
        this.tombstoneTtl = tombstoneTtl.toMillis();
        this.lastAlive = lastAlive;
        this.millis = millis;
        this.hasData = hasData;
        this.startedAt = millis.getAsLong();
        this.timeout = timeout.toMillis();
        this.written = List.copyOf(journal.readBaseline());
        this.restored = parse(written);
        this.baseline = restored;
        this.recoveredFounded = founded(written);
        this.held = Math.max(lastAlive, recoveredFounded);
        losses(written).forEach(l -> losses.put(l.key(), l));
        this.missed = Set.copyOf(losses.keySet());
        this.lost = partitionsOf(losses.values());
    }

    // --- what the members publish -------------------------------------------------------------

    /** What this member publishes now. */
    public synchronized State state() {
        return running
                ? new Running(open, List.copyOf(losses.values()), lastAlive, runningSince, founded)
                : new Recovering(lastAlive, List.copyOf(losses.values()));
    }

    /** Notes what a member publishes. */
    synchronized void recordChanged(MemberRecord record) {
        String uuid = record.uuid();
        memberStates.put(uuid, record.state());
        Optional<State> state = PersistenceAttribute.of(record.attributes());
        if (state.isPresent()) {
            states.put(uuid, state.get());
        } else {
            states.remove(uuid);
        }
        String accept = record.attributes().get(PersistenceAttribute.ACCEPT_KEY);
        if (accept != null) {
            accepted.addAll(List.of(accept.split(",")));
        }
    }

    // --- decisions ----------------------------------------------------------------------------

    /** A failed sync disqualifies all copies on this member until it restarts. */
    boolean journalFailed() {
        return journal.failure() != null;
    }

    /** Whether this member still waits; it is then placed nowhere. */
    public synchronized boolean recovering() {
        return !running;
    }

    /** Whether a direct answer of a serving member can change this member's step. */
    synchronized boolean awaitsConfirmation() {
        return !running || founded > 0;
    }

    /** Whether the persistent maps may be served on {@code partition} now: always true for the others. */
    public boolean allows(String map, int partition) {
        return !persistent.test(map) || (open && !lost.contains(partition));
    }

    /**
     * Whether the removal markers of {@code map} must stay whatever their age: those of a
     * persistent map, until {@code tombstoneTtl} after the persistent maps are served. Until then
     * a copy still to merge may hold a value the marker removes.
     */
    public boolean holdsTombstones(String map) {
        long since = openedAt;
        return persistent.test(map) && (since == 0 || millis.getAsLong() < since + tombstoneTtl);
    }

    /** Whether the persistent maps are served, lost partitions aside. */
    public boolean open() {
        return open;
    }

    /** Partitions of the persistent maps whose copies were all on members that did not come back with them. */
    public Set<Integer> lost() {
        return lost;
    }

    /** The members that held the copies of the lost partitions, as {@code host:port}. */
    public synchronized List<String> lostMembers() {
        return losses.values().stream()
                .flatMap(l -> l.holders().stream())
                .map(m -> m.host() + ":" + m.port())
                .distinct()
                .sorted()
                .toList();
    }

    /** Members of the baseline not in {@code view}, as {@code host:port}. */
    public synchronized List<String> awaited(ClusterView view) {
        List<String> awaited = new ArrayList<>();
        for (Entry e : baseline) {
            if (!view.contains(e.member().uuid())) {
                awaited.add(e.member().host() + ":" + e.member().port());
            }
        }
        return awaited;
    }

    /** When the wait for the baseline ends, in milliseconds since the epoch. */
    public long deadline() {
        return startedAt + timeout;
    }

    /** What an operator who accepts every loss known here publishes: their detections, separated by commas. */
    public synchronized String detections() {
        return String.join(
                ",", losses.values().stream().map(Loss::detection).distinct().toList());
    }

    /**
     * The losses of which a holder runs again with its data. Their partitions stay refused until {@link
     * #end}: the copies here must first wait for those of the holder.
     */
    synchronized List<Loss> returned() {
        return losses.values().stream()
                .filter(l -> l.holders().stream().anyMatch(m -> !m.uuid().equals(self.uuid()) && back(m, l)))
                .toList();
    }

    /** Whether {@code holder} runs with the copies {@code loss} is about. */
    private boolean back(Member holder, Loss loss) {
        return memberStates.containsKey(holder.uuid())
                && memberStates.get(holder.uuid()).counted()
                && states.get(holder.uuid()) instanceof Running r
                && r.lastAlive() > 0
                && r.founded() <= loss.held()
                && r.losses().stream().noneMatch(l -> l.key().equals(loss.key()));
    }

    /** Serves the partitions of {@code over} again. */
    synchronized void end(List<Loss> over) {
        for (Loss loss : over) {
            ended.add(loss.key());
            losses.remove(loss.key());
        }
        lost = partitionsOf(losses.values());
        save();
    }

    /**
     * Takes over the losses that the others publish; true when one is new here. {@code serving}:
     * those of the members that serve only, as another one may not know yet that a loss ended.
     */
    private boolean learnLosses(boolean serving) {
        boolean learned = false;
        for (Map.Entry<String, State> e : states.entrySet()) {
            if (e.getKey().equals(self.uuid())
                    || serving && !(e.getValue() instanceof Running peer && peer.serving())
                    || memberStates.get(e.getKey()) != MemberState.ALIVE) {
                continue;
            }
            for (Loss loss : e.getValue().losses()) {
                if (ended.contains(loss.key()) || losses.containsKey(loss.key())) {
                    continue;
                }
                if (bringsBack(loss)) {
                    ended.add(loss.key());
                    continue;
                }
                losses.put(loss.key(), loss);
                learned = true;
            }
        }
        if (learned) {
            lost = partitionsOf(losses.values());
        }
        return learned;
    }

    /** Whether this member recovered the copies {@code loss} is about. */
    private boolean bringsBack(Loss loss) {
        return loss.heldBy(self.uuid())
                && lastAlive > 0
                && recoveredFounded <= loss.held()
                && !missed.contains(loss.key());
    }

    private static Set<Integer> partitionsOf(Collection<Loss> losses) {
        return losses.stream().flatMap(l -> l.partitions().stream()).collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Takes the next step that {@code view} and the time allow. Returns true when what this member
     * publishes changed: it turned running (it must then be placed), it serves the persistent maps,
     * or the losses it knows changed.
     */
    synchronized boolean evaluate(ClusterView view) {
        return evaluate(view, null);
    }

    /** Only the responder to a sync initiated since this restart can attest to a running cluster. */
    synchronized boolean evaluate(ClusterView view, MemberRecord confirmed) {
        boolean turned = step(view, confirmed);
        save();
        return turned;
    }

    private boolean step(ClusterView view, MemberRecord confirmed) {
        Running server = confirmedServing(confirmed);
        boolean confirmedServing = server != null;
        // memberChanged runs before the initial view is installed. Even a zero timeout
        // must not declare every member (including this node) lost against that empty view.
        if (view.members().isEmpty() && !confirmedServing && !baseline.isEmpty()) {
            return false;
        }
        long now = millis.getAsLong();
        if (now >= startedAt + timeout) {
            timedOut = true;
        }
        boolean turned = false;
        if (!running) {
            // An in-flight announcement from before a power loss can reach the new process.
            // Treat a serving peer as a live cluster only on a fresh round trip, never on gossip.
            if (confirmedServing) {
                // A fresh peer proves availability. Other members may have served for longer.
                long joinedLate = hasData ? runningWithout(now) : 0;
                boolean keep = lastAlive > 0 && joinedLate <= tombstoneTtl || clusterLost();
                start(
                        now,
                        keep,
                        keep
                                ? null
                                : "the cluster ran without this member for " + Duration.ofMillis(joinedLate)
                                        + ", longer than tombstoneTtl " + Duration.ofMillis(tombstoneTtl));
                founded = server.founded();
                // The running cluster knows what is lost: a loss it no longer publishes ended without this member.
                losses.clear();
                lost = Set.of();
                learnLosses(true);
                openNow(now);
                turned = true;
            } else if (baseline.isEmpty() || (allPresent(view) && !servingMember())) {
                // Members that run already (waiting for the others, not serving) were last alive
                // before their own restart just as those that still recover.
                long newest = lastAlive;
                for (Entry e : baseline) {
                    State state = states.get(e.member().uuid());
                    if (state != null) {
                        newest = Math.max(newest, state.lastAlive());
                    }
                }
                // However old, copies that the others miss are kept.
                boolean needed = states.values().stream()
                        .flatMap(s -> s.losses().stream())
                        .anyMatch(this::bringsBack);
                boolean keep = lastAlive > 0 && (needed || lastAlive >= newest - tombstoneTtl);
                founded = baseline.isEmpty() && lastAlive == 0 ? now : recoveredFounded;
                start(
                        now,
                        keep,
                        keep
                                ? null
                                : "it was last alive " + Duration.ofMillis(newest - lastAlive)
                                        + " before another member of the cluster, longer than tombstoneTtl "
                                        + Duration.ofMillis(tombstoneTtl));
                turned = true;
            } else if (timedOut) {
                start(now, lastAlive > 0, lastAlive > 0 ? null : "it never recorded itself alive");
                turned = true;
            }
        }
        if (running) {
            turned |= learnLosses(open);
        }
        if (running && founded > 0) {
            if (confirmedServing && server.founded() < founded) {
                founded = server.founded();
                turned = true;
            }
            boolean yield = founded > 0 && (yielding || now < founded + timeout) && dataAwaited();
            if (yield && open) {
                open = false;
                openedAt = 0;
                turned = true;
                LOG.log(
                        System.Logger.Level.INFO,
                        "Persistent maps no longer served: this member started without data and waits for members"
                                + " that recover theirs");
            }
            yielding = yield;
        }
        if (running && !open && !yielding) {
            boolean whole = baseline.isEmpty() || allPresent(view) && allRunning();
            if (whole || timedOut) {
                List<Loss> found = findLosses(view, now);
                found.forEach(l -> losses.put(l.key(), l));
                lost = partitionsOf(losses.values());
                openNow(now);
                turned = true;
                if (!found.isEmpty()) {
                    LOG.log(
                            System.Logger.Level.ERROR,
                            partitionsOf(found).size() + " partition(s) of the persistent maps lost: their copies were"
                                    + " all on " + lostMembers() + ", which did not come back with their data"
                                    + (whole ? "" : " within " + Duration.ofMillis(timeout))
                                    + ". They stay unavailable until these members come back with it, or an operator"
                                    + " accepts the loss (Legio.acceptDataLoss, POST /cluster/persistence/accept-loss)");
                } else if (whole) {
                    LOG.log(System.Logger.Level.INFO, "Persistent maps served: every member of the cluster came back");
                } else {
                    LOG.log(
                            System.Logger.Level.WARNING,
                            "Persistent maps served without " + awaited(view) + ", which did not come back within "
                                    + Duration.ofMillis(timeout) + ": every partition has a copy on the others");
                }
            }
        }
        List<Loss> taken = losses.values().stream()
                .filter(l -> accepted.contains(l.detection()))
                .toList();
        if (!taken.isEmpty()) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Loss of " + partitionsOf(taken).size()
                            + " partition(s) of the persistent maps accepted: served empty");
            end(taken);
            if (losses.isEmpty()) {
                baseline = baseline.stream()
                        .filter(e -> view.contains(e.member().uuid()))
                        .toList();
            }
            turned = true; // publishes running without these losses
        }
        return turned;
    }

    private void openNow(long now) {
        if (!open) {
            openedAt = now;
            open = true;
        }
    }

    private void start(long now, boolean keep, String why) {
        if (!keep && hasData) {
            String reason = lastAlive == 0 ? "it never recorded itself alive" : why;
            if (heldByOthers()) {
                journal.discard();
                LOG.log(System.Logger.Level.WARNING, "Discarded the persistent maps of this member: " + reason);
            } else {
                Path aside = journal.setAside();
                LOG.log(
                        System.Logger.Level.ERROR,
                        "Persistent maps of this member not served, set aside in " + aside + ": " + reason
                                + ". They may hold confirmed writes that no other member has, and entries removed"
                                + " since. To check them before you delete this directory, see \"Copies set aside\""
                                + " in docs/reference/maps.md");
            }
        }
        // A crash can precede both the first periodic mark and graceful shutdown. Record liveness
        // after deciding the fate of the old copies and before acknowledging any new write.
        journal.markAlive(now);
        runningSince = now;
        running = true;
    }

    /**
     * Whether the others hold what this member confirmed before its start: each partition had a replica, in the
     * table of the restored baseline, on a member that serves since before this one was last alive. The dates that
     * a member publishes after a restart prove nothing: it may have stopped first, and served alone since. Nor does
     * a member out of the baseline, which this one ran without. One case stays unseen: this member was cut off
     * from the others less than {@link #DEAD_GRACE} before it died, so its baseline still names them.
     */
    private boolean heldByOthers() {
        Set<String> stayed = new HashSet<>();
        for (Entry e : restored) {
            String uuid = e.member().uuid();
            if (!uuid.equals(self.uuid())
                    && memberStates.get(uuid) == MemberState.ALIVE
                    && states.get(uuid) instanceof Running r
                    && r.serving()
                    && r.since() + DEAD_GRACE.toMillis() <= lastAlive) { // whatever the skew of the clocks
                stayed.add(uuid);
            }
        }
        PartitionTable table = restoredTable();
        for (int p = 0; p < partitionCount; p++) {
            if (table.replicas(p).stream().noneMatch(m -> stayed.contains(m.uuid()))) {
                return false;
            }
        }
        return true;
    }

    /** Whether a member holds data older than the maps this one started empty, and does not serve it yet. */
    private boolean dataAwaited() {
        return states.entrySet().stream()
                .anyMatch(e -> !e.getKey().equals(self.uuid())
                        // those of its own baseline ran with the maps recovered here
                        && restored.stream().noneMatch(r -> r.member().uuid().equals(e.getKey()))
                        && memberStates.get(e.getKey()).counted()
                        && switch (e.getValue()) {
                            case Recovering r -> r.lastAlive() > 0 && r.lastAlive() < founded;
                            case Running r -> !r.serving() && r.lastAlive() > 0 && r.lastAlive() < founded;
                        });
    }

    /** Whether {@code peer} serves maps that started empty after this member last held data, too recently to count. */
    private boolean startedEmpty(Running peer) {
        return hasData && lastAlive > 0 && peer.founded() > held && startedAt < peer.founded() + timeout;
    }

    /**
     * The state of {@code confirmed} when it proves that a cluster runs, or null. A direct answer
     * can arrive before the first view: only its own serving attribute counts.
     */
    private Running confirmedServing(MemberRecord confirmed) {
        if (confirmed == null || confirmed.uuid().equals(self.uuid()) || confirmed.state() != MemberState.ALIVE) {
            return null;
        }
        return states.get(confirmed.uuid()) instanceof Running peer
                        && peer.serving()
                        && (running || !startedEmpty(peer))
                        && memberStates.get(confirmed.uuid()) == MemberState.ALIVE
                        && PersistenceAttribute.of(confirmed.attributes())
                                .filter(peer::equals)
                                .isPresent()
                ? peer
                : null;
    }

    /**
     * How long the running members of the view ran without this member, at most; -1 when none
     * runs. A member that recovered counts the time before its restart it was alive after this
     * one, and the time since; never more than the time since this member was last alive.
     */
    private long runningWithout(long now) {
        long longest = -1;
        for (Map.Entry<String, State> e : states.entrySet()) {
            if (!e.getKey().equals(self.uuid())
                    && e.getValue() instanceof Running r
                    && r.serving()
                    && memberStates.get(e.getKey()) == MemberState.ALIVE) {
                long before = Math.max(0, r.lastAlive() - lastAlive);
                long without = before + Math.max(0, now - r.since());
                // the cluster cannot have run without this member while it was alive
                longest = Math.max(longest, lastAlive > 0 ? Math.min(without, Math.max(0, now - lastAlive)) : without);
            }
        }
        return longest;
    }

    /** A relayed serving record cannot substitute for a reply, even in a seemingly complete view. */
    private boolean servingMember() {
        return states.entrySet().stream()
                .anyMatch(e -> !e.getKey().equals(self.uuid())
                        && e.getValue() instanceof Running peer
                        && peer.serving()
                        && memberStates.get(e.getKey()).counted());
    }

    private boolean clusterLost() {
        return states.values().stream().anyMatch(s -> !s.losses().isEmpty());
    }

    private boolean allPresent(ClusterView view) {
        return baseline.stream().allMatch(e -> view.contains(e.member().uuid()));
    }

    private boolean allRunning() {
        return baseline.stream()
                .allMatch(e -> e.member().uuid().equals(self.uuid())
                        || states.get(e.member().uuid()) instanceof Running);
    }

    /**
     * The partitions whose replicas, in the table of the restored baseline, all are absent from {@code view}
     * or came back without data, grouped by replicas.
     */
    private List<Loss> findLosses(ClusterView view, long now) {
        PartitionTable table = restoredTable();
        String detection =
                Long.toString(now, 36) + "-" + Integer.toHexString(self.uuid().hashCode());
        Map<List<Member>, Set<Integer>> missing = new LinkedHashMap<>();
        for (int p = 0; p < partitionCount; p++) {
            List<Member> replicas = table.replicas(p);
            if (!replicas.isEmpty() && replicas.stream().noneMatch(m -> view.contains(m.uuid()) && !blank(m))) {
                List<Member> holders = replicas.stream()
                        .sorted(Comparator.comparing(Member::uuid))
                        .toList();
                missing.computeIfAbsent(holders, h -> new TreeSet<>()).add(p);
            }
        }
        return missing.entrySet().stream()
                .map(e -> new Loss(detection, held, e.getKey(), e.getValue()))
                .toList();
    }

    /** Where the copies were before this start, from the restored baseline. */
    private PartitionTable restoredTable() {
        Map<String, Topology> topologies = new HashMap<>();
        for (Entry e : restored) {
            if (e.topology() != null) {
                topologies.put(e.member().uuid(), e.topology());
            }
        }
        return PartitionTable.of(
                restored.stream().map(Entry::member).toList(), partitionCount, backupCount, List.of(), topologies);
    }

    /** Whether the maps of {@code member} started empty after this member was last alive. */
    private boolean blank(Member member) {
        State state = states.get(member.uuid());
        return !member.uuid().equals(self.uuid())
                && state != null
                && (state.lastAlive() == 0 || state instanceof Running r && r.founded() > held);
    }

    // --- baseline -----------------------------------------------------------------------------

    /**
     * Once running: records the data members placed in {@code table}, keeping for {@link
     * #DEAD_GRACE} those that died. Returns when to call again to drop one, or 0.
     */
    synchronized long placed(List<Member> placed, Map<String, Topology> topologies) {
        long now = millis.getAsLong();
        if (!running) {
            return 0;
        }
        Map<String, Entry> next = new LinkedHashMap<>();
        for (Member m : placed) {
            next.put(m.uuid(), new Entry(m, topologies.get(m.uuid())));
            absentSince.remove(m.uuid());
        }
        long recheck = 0;
        for (Entry e : baseline) {
            String uuid = e.member().uuid();
            if (next.containsKey(uuid) || memberStates.get(uuid) == MemberState.LEFT) {
                continue;
            }
            if (losses.values().stream().anyMatch(l -> l.heldBy(uuid))) {
                next.put(uuid, e); // still awaited
                continue;
            }
            long since = absentSince.computeIfAbsent(uuid, u -> now);
            long until = since + DEAD_GRACE.toMillis();
            if (now < until) {
                next.put(uuid, e);
                recheck = recheck == 0 ? until : Math.min(recheck, until);
            }
        }
        List<Entry> entries = new ArrayList<>(next.values());
        entries.sort((a, b) -> a.member().uuid().compareTo(b.member().uuid()));
        if (!entries.equals(baseline)) {
            // A member that started blank just before counts, at the next start, as one that lost its
            // data if this member is last known alive before it (blank()). The mark goes first: a
            // baseline never names a member younger than the mark beside it.
            journal.markAlive(now);
            baseline = List.copyOf(entries);
        }
        save();
        return recheck;
    }

    private static final char SEPARATOR = '\t';
    /** Starts the line of the losses, then of the date the copies started empty; no uuid starts so. */
    private static final String LOSSES = "#losses" + SEPARATOR;

    private static final String FOUNDED = "#founded" + SEPARATOR;

    /** Writes the baseline, the losses and the date the copies here started empty, when one changed. */
    private void save() {
        if (!running) {
            return;
        }
        List<String> lines = lines(baseline);
        if (!losses.isEmpty()) {
            lines.add(LOSSES + Loss.encode(List.copyOf(losses.values())));
        }
        if (founded > 0) {
            lines.add(FOUNDED + founded);
        }
        if (!lines.equals(written)) {
            journal.writeBaseline(lines);
            written = List.copyOf(lines);
        }
    }

    private static List<Loss> losses(List<String> lines) {
        try {
            for (String line : lines) {
                if (line.startsWith(LOSSES)) {
                    return Loss.decode(line.substring(LOSSES.length()));
                }
            }
        } catch (IllegalArgumentException malformed) {
            LOG.log(System.Logger.Level.WARNING, "Ignored malformed losses next to the journals");
        }
        return List.of();
    }

    private static long founded(List<String> lines) {
        try {
            for (String line : lines) {
                if (line.startsWith(FOUNDED)) {
                    return Long.parseLong(line.substring(FOUNDED.length()));
                }
            }
        } catch (NumberFormatException malformed) {
            LOG.log(System.Logger.Level.WARNING, "Ignored a malformed date next to the journals");
        }
        return 0;
    }

    static List<String> lines(List<Entry> baseline) {
        List<String> lines = new ArrayList<>();
        for (Entry e : baseline) {
            Member m = e.member();
            Topology t = e.topology();
            lines.add(String.join(
                    String.valueOf(SEPARATOR),
                    m.uuid(),
                    m.host(),
                    Integer.toString(m.port()),
                    t == null ? "" : t.zone(),
                    t == null ? "" : t.rack(),
                    t == null ? "" : t.host()));
        }
        return lines;
    }

    static List<Entry> parse(List<String> lines) {
        List<Entry> entries = new ArrayList<>();
        for (String line : lines) {
            if (line.startsWith(LOSSES) || line.startsWith(FOUNDED)) {
                continue;
            }
            String[] f = line.split(String.valueOf(SEPARATOR), -1);
            if (f.length != 6) {
                LOG.log(System.Logger.Level.WARNING, "Ignored a malformed baseline line");
                continue;
            }
            try {
                Topology t = new Topology(f[3], f[4], f[5]);
                entries.add(new Entry(new Member(f[0], f[1], Integer.parseInt(f[2]), false), t.declared() ? t : null));
            } catch (IllegalArgumentException malformed) {
                LOG.log(System.Logger.Level.WARNING, "Ignored a malformed baseline line");
            }
        }
        entries.sort((a, b) -> a.member().uuid().compareTo(b.member().uuid()));
        return List.copyOf(entries);
    }
}
