package io.fginc.legio.workflow;

import io.fginc.legio.JobRefusedException;
import io.fginc.legio.JobRefusedException.Reason;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.batch.MissingArtifactException;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.workflow.WorkflowHistory.Cause;
import io.fginc.legio.workflow.internal.Conducting;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/// The workflows this member conducts, and the takeover of those nobody conducts.
///
/// Every decision of a conductor changes the revision of its workflow, at least every
/// [Conductor#RENEWAL]. A member that sees the same revision for [#LEASE] on its own clock, or whose view no
/// longer holds the conductor, claims a new mandate. Two members that do so at once get one mandate: the
/// registry accepts the first.
final class Conductors implements Conducting {
    static final Duration LEASE = Duration.ofSeconds(10);
    private static final Duration WARNING = Duration.ofMinutes(1);

    /// How long a read waits for a submission to withdraw its record.
    private static final Duration WITHDRAWN = Duration.ofSeconds(5);

    /// Packages the frozen code sees besides those of a batch: the tasks, the datasets, and the ready-made steps of the
    /// optional module `legio-workflow-yaml`, needed only by a workflow described in a file.
    private static final String[] PACKAGES = {
        Workflows.class.getPackageName(),
        Datasets.class.getPackageName(),
        Workflows.class.getPackageName() + ".yaml.internal"
    };
    /// Codes this member keeps open for the tasks of the Dataset steps.
    private static final int OPENED = 16;

    /// Workflows of one list: each one is a question to the voters.
    private static final int LISTED = 200;
    /// Characters of a value in the list.
    private static final int SHOWN = 100;

    private static final System.Logger LOG = System.getLogger(Workflows.class.getName());

    private final WorkflowProvider provider;
    private final Map<String, Conductor> running = new ConcurrentHashMap<>();
    /// Calls in progress that record a workflow under this member, then launch it. By workflow.
    private final Map<String, Integer> launching = new ConcurrentHashMap<>();
    private volatile boolean closed;

    /// Last revision seen of the workflows others conduct, and since when. For the thread that scans.
    private record Seen(long revision, long since) {}

    private final Map<String, Seen> seen = new HashMap<>();
    private final Map<String, Long> warned = new HashMap<>();

    Conductors(WorkflowProvider provider) {
        this.provider = provider;
    }

    /// The immutable part of the record.
    ///
    /// @param digest SHA-256 of the definition
    /// @param source SHA-256 of the [WorkflowSource], or null without one
    /// @param environment versions that compute it
    /// @param registration under which its objects are kept, see [ParentBatches.Registration]
    /// @param objects prefix of the maps of the frozen objects
    record Acceptance(
            String digest, String source, long millis, String environment, String registration, String objects) {
        String encode() {
            String digests = source == null ? digest : digest + "+" + source;
            return String.join("\n", digests, Long.toString(millis), environment, registration, objects);
        }

        static Acceptance of(Entry entry) {
            String[] parts = entry.plan().split("\n", 5);
            int plus = parts[0].indexOf('+');
            return new Acceptance(
                    plus < 0 ? parts[0] : parts[0].substring(0, plus),
                    plus < 0 ? null : parts[0].substring(plus + 1),
                    Long.parseLong(parts[1]),
                    parts[2],
                    parts[3],
                    parts[4]);
        }

        WorkflowReceipt receipt(String id, boolean created) {
            return new WorkflowReceipt(id, digest, Instant.ofEpochMilli(millis), created);
        }

        /// @throws JobRefusedException if the same request cannot get the receipt of this workflow
        void requireSame(Entry entry, String digest, String objects) {
            if (!this.objects.equals(objects)) {
                throw new JobRefusedException(
                        entry.id(), Reason.CONFLICT, "this workflow keeps its objects in '" + this.objects + "'", null);
            }
            if (!this.digest.equals(digest)) {
                throw new JobRefusedException(
                        entry.id(),
                        Reason.CONFLICT,
                        "this workflow has another definition. Submit the new code, inputs or steps under another"
                                + " identifier",
                        null);
            }
            if (entry.active() && !environment.equals(ParentBatches.environment())) {
                throw new JobRefusedException(
                        entry.id(),
                        Reason.UNAVAILABLE,
                        "accepted with " + environment + ", this member runs " + ParentBatches.environment()
                                + ": finish it with the former version, or submit it under another identifier",
                        null);
            }
        }
    }

    ParentBatches batches(String workflow, String objects) {
        return ParentBatches.on(provider.node(), objects, workflow, PACKAGES);
    }

    private final Map<StepClasses.Reference, StepClasses> opened = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<StepClasses.Reference, StepClasses> eldest) {
            return size() > OPENED;
        }
    };

    /// The classes of a stage computed here, opened once while they stay among the most recent.
    StepClasses opened(StepClasses.Reference code) {
        synchronized (opened) {
            var known = opened.get(code);
            if (known == null) {
                known = code.load(MemberContext.of(provider.node()), batches(code.workflow(), code.objects()));
                opened.put(code, known);
            }
            return known;
        }
    }

    private boolean available() {
        LegioNode node = provider.node();
        if (closed || !MemberContext.of(node).isRunning()) return false;
        var membership = provider.host().membership();
        return membership.joined() && !membership.inMaintenance();
    }

    /// Whether the maps answer, so that nobody claims a workflow it could not carry on, or forgets one whose
    /// registration is only out of reach.
    boolean serving() {
        var persistence = provider.node().persistence();
        return (persistence.phase() == PersistenceInfo.Phase.SERVING
                        || persistence.phase() == PersistenceInfo.Phase.NONE)
                && persistence.lostPartitions().isEmpty();
    }

    // --- takeover

    @Override
    public void scan() {
        if (!available()) return;
        try {
            if (!serving()) return;
            var active = provider.mandates().ids(true);
            seen.keySet().retainAll(active);
            warned.keySet().retainAll(active);
            for (String id : active) {
                if (running.containsKey(id)) continue;
                try {
                    inspect(id);
                } catch (RuntimeException failure) {
                    warn(id, "cannot be taken over yet: " + failure.getMessage());
                }
            }
        } catch (RuntimeException unavailable) {
            LOG.log(System.Logger.Level.DEBUG, "The registry of the workflows does not answer", unavailable);
        }
    }

    /// To call before the registry records a workflow under this member, so that [#scan] does not take it for one
    /// this member left behind. Then always [#launched].
    void launching(String id) {
        launching.merge(id, 1, Integer::sum);
    }

    /// The call launched the workflow, or gave up: the next scan then takes over what was recorded.
    void launched(String id) {
        launching.computeIfPresent(id, (same, calls) -> calls == 1 ? null : calls - 1);
    }

    private void inspect(String id) {
        var entry = provider.mandates().read(id);
        if (entry == null || !entry.active()) return;
        // In this order, and once the record is read: a call launches before it leaves the first map.
        if (launching.containsKey(id) || running.containsKey(id)) return;
        var cause = abandoned(entry);
        if (cause == null) return;
        var progress = Progress.decode(entry.checkpoint());
        var acceptance = Acceptance.of(entry);
        // Stopping needs no code, so any version can do it.
        if (!progress.cancelled() && !acceptance.environment().equals(ParentBatches.environment())) {
            warn(
                    id,
                    "waits for members running " + acceptance.environment() + ", this one runs "
                            + ParentBatches.environment());
            return;
        }
        // Loaded first: a workflow whose definition or code is missing keeps its record as it is.
        var loaded = load(id, acceptance, progress.cancelled());
        if (!progress.cancelled()
                && loaded.definition().needsDatasets()
                && provider.node().service(Datasets.class).isEmpty()) {
            warn(id, "waits for a member with Datasets.SERVICE");
            return;
        }
        if (!progress.cancelled()) {
            for (String destination : loaded.definition().destinations()) {
                if (Destinations.find(destination) != null) continue;
                warn(id, "waits for a member with the destination '" + destination + "'");
                return;
            }
        }
        var host = provider.host();
        var history = progress.history()
                .takenOver(host.membership().self(), cause, host.clock().millis());
        var claimed = provider.mandates().claim(entry, progress.with(history).encode());
        if (claimed == null) return;
        seen.remove(id);
        LOG.log(System.Logger.Level.INFO, "This member now conducts workflow " + id);
        launch(claimed, loaded);
    }

    /// {@return why nobody conducts this workflow any more, or null if someone may}
    private Cause abandoned(Entry entry) {
        var membership = provider.host().membership();
        var view = membership.view();
        // This member stopped and came back, or lost the answer to its own claim.
        if (entry.owner().equals(membership.self().uuid())) return Cause.RESTARTED;
        if (!view.contains(entry.owner())) return Cause.LEFT;
        if (view.maintenance().contains(entry.owner())) return Cause.MAINTENANCE;
        long now = provider.host().clock().nanos();
        var last = seen.get(entry.id());
        if (last == null || last.revision() != entry.revision()) {
            seen.put(entry.id(), new Seen(entry.revision(), now));
            return null;
        }
        return now - last.since() >= LEASE.toNanos() ? Cause.SILENT : null;
    }

    private void warn(String id, String message) {
        long now = provider.host().clock().nanos();
        var last = warned.get(id);
        if (last != null && now - last < WARNING.toNanos()) return;
        warned.put(id, now);
        LOG.log(System.Logger.Level.WARNING, "Workflow " + id + " " + message);
    }

    // --- conductors

    /// A definition and what it takes to run it.
    record Loaded(Definition definition, Acceptance acceptance, ParentBatches batches, ClassLoader classes) {}

    /// @param stopping whether the steps only have to stop, without their classes
    /// @throws io.fginc.legio.batch.MissingArtifactException if the definition or the code is missing
    /// @throws IllegalArgumentException if this member refuses a task
    Loaded load(String id, Acceptance acceptance, boolean stopping) {
        var batches = batches(id, acceptance.objects()).under(acceptance.registration());
        var definition = Definition.decode(batches.definition(acceptance.digest()));
        if (stopping) return new Loaded(definition, acceptance, batches, null);
        return new Loaded(definition, acceptance, batches, verified(definition, batches));
    }

    /// {@return the frozen classes, once they were checked against the tasks}
    ClassLoader verified(Definition definition, ParentBatches batches) {
        var classes = batches.loader(new io.fginc.legio.batch.FrozenCode(definition.code()));
        definition.verify(MemberContext.of(provider.node()), classes);
        return classes;
    }

    /// Conducts under this mandate, unless this member already has a later one.
    void launch(Entry entry, Loaded loaded) {
        var host = provider.host();
        var member = MemberContext.of(provider.node());
        // The work asks its own conductor whether to go on.
        var holder = new Conductor[1];
        var batches = new BatchSteps(
                member,
                loaded.batches(),
                loaded.definition(),
                loaded.classes(),
                loaded.definition().keys(),
                loaded.acceptance().registration(),
                () -> holder[0].conducting());
        var datasets =
                new DatasetSteps(provider.node(), batches, loaded.acceptance().objects());
        var work = new Steps(batches, datasets, new ExportSteps(datasets));
        var conductor = new Conductor(
                provider.mandates(), host.scheduler(), host.clock(), loaded.definition(), work, entry, this::available);
        holder[0] = conductor;
        var kept = running.compute(entry.id(), (id, former) -> {
            if (former != null && former.mandate() >= entry.mandate()) return former;
            if (former != null) former.stop();
            return conductor;
        });
        if (kept != conductor) return;
        host.scheduler().execute("workflow", () -> {
            try {
                conductor.run();
            } finally {
                running.remove(entry.id(), conductor);
            }
        });
    }

    // --- history

    /// {@return the facts of a workflow, or null if it is unknown or not among those shown}
    WorkflowHistory history(String id, Predicate<Entry> shown) {
        var entry = provider.mandates().read(id);
        if (entry == null || !shown.test(entry)) return null;
        try {
            return history(entry);
        } catch (MissingArtifactException missing) {
            if (forgottenSince(entry)) return history(id, shown);
            throw missing;
        }
    }

    /// Whether a workflow whose definition is gone was forgotten since its record was read. A submission can
    /// record a workflow that another call just forgot: it withdraws the record at once, and this waits for it.
    /// Any other record without its definition lost it.
    boolean forgottenSince(Entry read) {
        var host = provider.host();
        var acceptance = Acceptance.of(read);
        var batches = batches(read.id(), acceptance.objects()).under(acceptance.registration());
        long deadline = host.clock().nanos() + WITHDRAWN.toNanos();
        while (true) {
            var now = provider.mandates().read(read.id());
            if (now == null || !now.plan().equals(read.plan())) return true;
            if (!now.active() || batches.lasts() || host.clock().nanos() - deadline >= 0) return false;
            try {
                host.scheduler().sleep(Duration.ofMillis(20));
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    private WorkflowHistory history(Entry entry) {
        var acceptance = Acceptance.of(entry);
        var progress = Progress.decode(entry.checkpoint());
        // No class of the application is loaded, as for a status.
        var batches = batches(entry.id(), acceptance.objects());
        var definition = Definition.decode(batches.definition(acceptance.digest()));
        var tasks = Progress.tasks(definition);
        var statuses = Workflows.steps(definition, acceptance.registration(), progress, batches);
        var keys = definition.keys();
        var history = progress.history();
        var steps = new ArrayList<WorkflowHistory.Step>();
        for (int i = 0; i < tasks.size(); i++) {
            var span = history.steps().get(i);
            var status = statuses.get(i);
            steps.add(new WorkflowHistory.Step(
                    status.name(),
                    keys.get(status.name()),
                    tasks.get(i).kind(),
                    tasks.get(i).dependsOn(),
                    status.state(),
                    status.child(),
                    status.attempts(),
                    time(span.started()),
                    time(span.ended()),
                    span.usage()));
        }
        var events = history.events().stream()
                .map(event -> new WorkflowHistory.Event(
                        event.kind(),
                        event.step() == History.WHOLE
                                ? null
                                : tasks.get(event.step()).name(),
                        time(event.from()),
                        event.lasts() ? null : time(event.until()),
                        event.member(),
                        event.cause(),
                        event.attempt(),
                        event.count(),
                        event.error()))
                .toList();
        return history(
                entry, definition.code(), source(batches, acceptance.source()), acceptance, progress, steps, events);
    }

    /// {@return the file of a workflow, or null without one} What is lost only hides the file.
    private static WorkflowSource source(ParentBatches batches, String digest) {
        if (digest == null) return null;
        try {
            return WorkflowSource.decode(batches.definition(digest));
        } catch (MissingArtifactException | IllegalArgumentException lost) {
            return null;
        }
    }

    /// Sources of the workflows listed, without their texts. They never change.
    private final Map<String, WorkflowSource> listed = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, WorkflowSource> eldest) {
            return size() > 2 * LISTED;
        }
    };

    private WorkflowSource listed(String id, Acceptance acceptance) {
        if (acceptance.source() == null) return null;
        synchronized (listed) {
            var known = listed.get(acceptance.source());
            if (known != null) return known;
        }
        var source = source(batches(id, acceptance.objects()), acceptance.source());
        if (source == null) return null;
        var values = source.values().stream()
                .map(value -> value.text().length() <= SHOWN
                        ? value
                        : new WorkflowSource.Value(value.name(), value.text().substring(0, SHOWN) + "…", value.given()))
                .toList();
        var head = new WorkflowSource(source.name(), "", values, source.steps());
        synchronized (listed) {
            listed.put(acceptance.source(), head);
        }
        return head;
    }

    /// @param code null for a line of the list, which does not read the definition
    private static WorkflowHistory history(
            Entry entry,
            String code,
            WorkflowSource source,
            Acceptance acceptance,
            Progress progress,
            List<WorkflowHistory.Step> steps,
            List<WorkflowHistory.Event> events) {
        var history = progress.history();
        return new WorkflowHistory(
                entry.id(),
                code,
                source,
                progress.state(entry.active()),
                Instant.ofEpochMilli(acceptance.millis()),
                history.submitter().isEmpty() ? null : history.submitter(),
                entry.owner(),
                time(history.last()),
                steps,
                events,
                history.dropped(),
                history.addresses());
    }

    private static Instant time(long millis) {
        return millis == History.NEVER ? null : Instant.ofEpochMilli(millis);
    }

    @Override
    public byte[] answer(String operation, byte[] payload) {
        long now = provider.host().clock().millis();
        String json = switch (operation) {
            case WorkflowProvider.LIST -> list(now);
            case WorkflowProvider.HISTORY -> {
                var history = history(new String(payload, StandardCharsets.UTF_8), entry -> true);
                yield history == null ? "" : HistoryJson.one(history, now);
            }
            default -> throw new IllegalArgumentException("Unknown workflow operation " + operation);
        };
        return json.getBytes(StandardCharsets.UTF_8);
    }

    /// Those in progress first, then the others by descending identifier: the latest first when it holds a date.
    private String list(long now) {
        var mandates = provider.mandates();
        var ids = new LinkedHashSet<>(mandates.ids(true));
        var all = new TreeSet<>(mandates.ids(false));
        ids.addAll(all.descendingSet());
        var lines = new ArrayList<HistoryJson.Line>();
        for (String id : ids) {
            if (lines.size() == LISTED) break;
            var entry = mandates.read(id);
            if (entry == null) continue; // forgotten meanwhile
            var progress = Progress.decode(entry.checkpoint());
            var steps = progress.steps().stream()
                    .collect(Collectors.groupingBy(Progress.Step::state, TreeMap::new, Collectors.counting()));
            long takeovers = progress.history().events().stream()
                    .filter(event -> event.kind() == WorkflowHistory.Event.Kind.TAKEOVER)
                    .count();
            var acceptance = Acceptance.of(entry);
            lines.add(new HistoryJson.Line(
                    history(entry, null, listed(id, acceptance), acceptance, progress, List.of(), List.of()),
                    steps,
                    takeovers));
        }
        return HistoryJson.list(lines, ids.size(), now);
    }

    @Override
    public void close() {
        closed = true;
        running.values().forEach(Conductor::stop);
    }
}
