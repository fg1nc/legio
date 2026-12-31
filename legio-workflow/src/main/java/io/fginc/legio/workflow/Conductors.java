package io.fginc.legio.workflow;

import io.fginc.legio.JobRefusedException;
import io.fginc.legio.JobRefusedException.Reason;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.workflow.internal.Conducting;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/// The workflows this member conducts, and the takeover of those nobody conducts.
///
/// Every decision of a conductor changes the revision of its workflow, at least every
/// [Conductor#RENEWAL]. A member that sees the same revision for [#LEASE] on its own clock, or whose view no
/// longer holds the conductor, claims a new mandate. Two members that do so at once get one mandate: the
/// registry accepts the first.
final class Conductors implements Conducting {
    static final Duration LEASE = Duration.ofSeconds(10);
    private static final Duration WARNING = Duration.ofMinutes(1);
    /// Packages the frozen code sees besides those of a batch: the tasks and the datasets.
    /// Packages the members give to the frozen code. The last one holds the ready-made steps of the optional module
    /// `legio-workflow-yaml`: only a workflow described in a file needs it.
    private static final String[] PACKAGES = {
        Workflows.class.getPackageName(),
        Datasets.class.getPackageName(),
        Workflows.class.getPackageName() + ".yaml.internal"
    };
    /// Codes this member keeps open for the tasks of the Dataset steps.
    private static final int OPENED = 16;

    private static final System.Logger LOG = System.getLogger(Workflows.class.getName());

    private final WorkflowProvider provider;
    private final Map<String, Conductor> running = new ConcurrentHashMap<>();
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
    /// @param environment versions that compute it
    /// @param registration under which its objects are kept, see [ParentBatches.Registration]
    /// @param objects prefix of the maps of the frozen objects
    record Acceptance(String digest, long millis, String environment, String registration, String objects) {
        String encode() {
            return String.join("\n", digest, Long.toString(millis), environment, registration, objects);
        }

        static Acceptance of(Entry entry) {
            String[] parts = entry.plan().split("\n", 5);
            return new Acceptance(parts[0], Long.parseLong(parts[1]), parts[2], parts[3], parts[4]);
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

    /// Whether the maps answer, so that nobody claims a workflow it could not carry on.
    private boolean serving() {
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

    private void inspect(String id) {
        var entry = provider.mandates().read(id);
        if (entry == null || !entry.active() || !abandoned(entry)) return;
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
        var claimed = provider.mandates().claim(entry, entry.checkpoint());
        if (claimed == null) return;
        seen.remove(id);
        LOG.log(System.Logger.Level.INFO, "This member now conducts workflow " + id);
        launch(claimed, loaded);
    }

    private boolean abandoned(Entry entry) {
        var membership = provider.host().membership();
        var view = membership.view();
        // This member stopped and came back, or lost the answer to its own claim.
        if (entry.owner().equals(membership.self().uuid())) return true;
        if (!view.contains(entry.owner()) || view.maintenance().contains(entry.owner())) return true;
        long now = provider.host().clock().nanos();
        var last = seen.get(entry.id());
        if (last == null || last.revision() != entry.revision()) {
            seen.put(entry.id(), new Seen(entry.revision(), now));
            return false;
        }
        return now - last.since() >= LEASE.toNanos();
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

    @Override
    public void close() {
        closed = true;
        running.values().forEach(Conductor::stop);
    }
}
