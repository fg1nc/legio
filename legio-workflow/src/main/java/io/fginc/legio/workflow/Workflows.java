package io.fginc.legio.workflow;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.JobRefusedException.Reason;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.MissingArtifactException;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceDirectory.Target;
import io.fginc.legio.workflow.Conductors.Acceptance;
import io.fginc.legio.workflow.WorkflowStatus.StepState;
import io.fginc.legio.workflow.internal.Conducting;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/// Runs workflows of batch, Dataset and export steps to their end, whatever happens to the members.
///
/// ```java
/// var workflows = Workflows.on(node, "risk-objects");
/// var receipt = workflows.submit(close);
/// // Later, from any member
/// var status = workflows.status("close-2026-12-24");
/// if (status.state() == WorkflowStatus.State.SUCCEEDED) {
///     var losses = node.<Long, Batch.Result<Double>>memberMap(status.step("losses").output());
/// }
/// ```
///
/// One member conducts each workflow, and another takes over when it leaves. Independent steps run at the
/// same time, up to 32 per workflow. After the stop of every member, the steps already finished keep their
/// output. The others go on: a batch step after its last committed segment, a Dataset step from its beginning.
/// An export starts again under the same identifier, so that its destination keeps it once.
///
/// Every member that computes enables [#COORDINATION] and has this module. With a Dataset or export step, it
/// also enables [Datasets#SERVICE], which needs the module `legio-dataset`, and has each [ExportDestination]
/// that the workflow names. The cluster otherwise follows the
/// rules of [DurableBatches], with one persistent family of maps: `risk-objects*`. A workflow starts and
/// ends with the same Legio version and major Java version.
///
/// Any member with the service can follow, cancel and forget every workflow. Everything a workflow wrote stays
/// on disk until [#forget].
public final class Workflows {
    /// Enable on every member that computes, with the same fixed CP voters. It brings
    /// [io.fginc.legio.batch.Batch#COORDINATION] and the compute service.
    public static final Capability COORDINATION = WorkflowProvider.SERVICE;

    static {
        Conducting.serve(Conductors::new);
    }

    /// Time for the service of a member that just joined to be known here.
    private static final Duration PATIENCE = Duration.ofSeconds(5);

    private final MemberContext local;
    private final WorkflowProvider provider;
    private final Conductors conductors;
    private final Mandates registry;
    private final String objects;

    private Workflows(LegioNode node, String objects) {
        DurableBatches.on(node, objects); // checks the name and the services it needs
        this.objects = objects;
        local = MemberContext.of(node);
        provider = local.engine(WorkflowProvider.class);
        if (provider == null) {
            throw new IllegalStateException("Workflows.COORDINATION is not enabled on this member");
        }
        conductors = (Conductors) provider.conducting();
        registry = provider.mandates();
    }

    /// @param node member with [#COORDINATION] enabled
    /// @param objects prefix of the maps keeping the frozen objects, as given to [DurableBatches#on] to freeze
    ///     the code and the inputs. The outputs of the steps go there too
    /// @throws IllegalStateException if the service is not enabled
    public static Workflows on(LegioNode node, String objects) {
        return new Workflows(node, objects);
    }

    // --- submission

    /// Accepts a workflow. Its definition, code and inputs are checked and on disk before the decision, and
    /// the decision is on the disk of a majority of the voters before the receipt.
    ///
    /// The same request gives the same receipt, from any member and even once the workflow is over: a failed
    /// or cancelled workflow does not start again. To run it again, or to change its code, its inputs or its
    /// steps, choose another identifier, or [forget][#forget] this one first.
    ///
    /// On blank machines where a backup of the maps was restored, submit again the workflows that were not over:
    /// each step whose output is in the backup keeps it, and the others go on or start again.
    ///
    /// @throws IllegalArgumentException if a task needs a class missing from the frozen code or refused by the
    ///     serialization filter
    /// @throws JobRefusedException `CONFLICT` if the identifier has another definition, `UNAVAILABLE` if the
    ///     cluster would not keep or compute the workflow. Nothing is accepted
    /// @throws io.fginc.legio.batch.MissingArtifactException if the code or an input is absent or altered
    /// @throws UnknownOutcomeException if the workflow may have been accepted: send the same request again
    public WorkflowReceipt submit(Workflow workflow) throws InterruptedException {
        var definition = workflow.definition();
        String id = definition.id();
        byte[] bytes = definition.encode();
        String digest = Definition.sha256(bytes);
        var known = read(id);
        if (known != null) return known(known, digest);

        requireService(id, COORDINATION, "enable Workflows.COORDINATION on");
        if (definition.needsDatasets()) requireService(id, Datasets.SERVICE, "enable Datasets.SERVICE on");
        for (String destination : definition.destinations()) {
            requireService(id, Destinations.capability(destination), "put the destination '" + destination + "' on");
        }
        var batches = conductors.batches(id, objects);
        var former = batches.registration();
        if (former != null && former.ending()) {
            // A call to forget goes on, or stopped before its end.
            try {
                forget(id);
            } catch (IllegalStateException accepted) {
                throw forgotten(id);
            }
        }
        var classes = conductors.verified(definition, batches);
        String registration = register(definition, bytes, batches);
        String source = workflow.source() == null
                ? null
                : define(id, workflow.source().encode(), batches).digest();
        long now = local.clock().millis();
        var acceptance = new Acceptance(digest, source, now, ParentBatches.environment(), registration, objects);
        conductors.launching(id);
        try {
            var entry = registry.create(
                    id,
                    acceptance.encode(),
                    Progress.first(definition, self(), now).encode());
            if (entry == null) {
                // Another submission came first.
                known = registry.read(id);
                if (known != null) return known(known, digest);
                throw forgotten(id);
            }
            if (!stands(entry)) {
                withdraw(entry);
                throw forgotten(id);
            }
            conductors.launch(
                    entry, new Conductors.Loaded(definition, acceptance, batches.under(registration), classes));
            return acceptance.receipt(id, true);
        } catch (JobRefusedException refused) {
            throw refused;
        } catch (LegioException lost) {
            throw new UnknownOutcomeException(
                    "Workflow " + id + " may have been accepted; send it again (" + lost.getMessage() + ")", lost);
        } finally {
            conductors.launched(id);
        }
    }

    /// Keeps the definition, the code and the inputs. A call to forget may delete them meanwhile.
    /// @return name of the registration that keeps them, as long as it [stands][#stands]
    private static String register(Definition definition, byte[] bytes, ParentBatches batches)
            throws InterruptedException {
        var inputs = definition.nodes().stream()
                .filter(Definition.Input.class::isInstance)
                .map(input -> ((Definition.Input) input).snapshot())
                .toList();
        var defined = define(definition.id(), bytes, batches);
        try {
            batches.keep(List.of(new FrozenCode(definition.code())), inputs);
        } catch (IllegalStateException ending) {
            throw forgotten(definition.id());
        }
        return defined.registration();
    }

    private record Defined(String digest, String registration) {}

    private static Defined define(String id, byte[] bytes, ParentBatches batches) throws InterruptedException {
        String digest;
        try {
            digest = batches.define(bytes);
        } catch (IllegalStateException | MissingArtifactException ending) {
            throw forgotten(id);
        }
        var registration = batches.registration();
        if (registration == null || !registration.definitions().contains(digest)) throw forgotten(id);
        return new Defined(digest, registration.name());
    }

    /// Whether the registration of a recorded workflow goes on. Whoever forgets asks for the end, reads the
    /// record, then decides: after this answer, it finds the record.
    private boolean stands(Entry entry) throws InterruptedException {
        var batches = conductors
                .batches(entry.id(), objects)
                .under(Acceptance.of(entry).registration());
        var asked = batches.registration();
        if (asked != null && asked.ending()) batches.reopen(asked);
        return batches.lasts();
    }

    /// Deletes the record of a submission that gave no receipt.
    private void withdraw(Entry created) {
        for (var entry = created; entry != null && entry.plan().equals(created.plan()); ) {
            if (registry.forget(entry)) return;
            entry = registry.read(created.id());
        }
    }

    private static JobRefusedException forgotten(String id) {
        return new JobRefusedException(id, Reason.UNAVAILABLE, "forgotten meanwhile: send it again", null);
    }

    private Entry read(String id) {
        try {
            return registry.read(id);
        } catch (LegioException unavailable) {
            throw new JobRefusedException(id, Reason.UNAVAILABLE, "no majority of the voters", unavailable);
        }
    }

    private WorkflowReceipt known(Entry entry, String digest) throws InterruptedException {
        var acceptance = Acceptance.of(entry);
        acceptance.requireSame(entry, digest, objects);
        // Its submission is maybe about to withdraw it, unless its member stopped.
        if (entry.active() && !stands(entry)) {
            throw new JobRefusedException(
                    entry.id(),
                    Reason.UNAVAILABLE,
                    "forgotten meanwhile: send it again, or forget it first if this answer stays the same",
                    null);
        }
        return acceptance.receipt(entry.id(), false);
    }

    /// A member that computes without this service or destination would fail the first packet it receives,
    /// or could not take the workflow over.
    private void requireService(String id, Capability needed, String advice) throws InterruptedException {
        var host = provider.host();
        long deadline = host.clock().nanos() + PATIENCE.toNanos();
        while (true) {
            // A destination alone answers no call: it is looked for beside this service.
            var ready = host.directory().targets(COORDINATION, Set.of(needed)).stream()
                    .map(Target::uuid)
                    .collect(Collectors.toSet());
            var missing = host.directory().targets(ClusterExecutor.SERVICE).stream()
                    .map(Target::uuid)
                    .filter(member -> !ready.contains(member))
                    .sorted()
                    .toList();
            if (missing.isEmpty()) return;
            if (host.clock().nanos() - deadline >= 0) {
                throw new JobRefusedException(
                        id, Reason.UNAVAILABLE, advice + " every member that computes: " + missing + " lack it", null);
            }
            host.scheduler().sleep(Duration.ofMillis(50));
        }
    }

    // --- follow-up

    /// {@return where a workflow stands, or null if no workflow of these objects has this identifier} It stays
    /// readable once the workflow is over and after the stop of every member.
    ///
    /// @throws LegioException if the voters or the maps do not answer: call again
    public WorkflowStatus status(String id) {
        var entry = registry.read(id);
        if (!mine(entry)) return null;
        var acceptance = Acceptance.of(entry);
        var progress = Progress.decode(entry.checkpoint());
        // Only its names and keys are read here: no class of the application is loaded.
        var batches = conductors.batches(id, objects);
        Definition definition;
        try {
            definition = Definition.decode(batches.definition(acceptance.digest()));
        } catch (MissingArtifactException missing) {
            var next = registry.read(id);
            if (next != null && next.plan().equals(entry.plan())) throw missing;
            return status(id); // forgotten meanwhile
        }
        return new WorkflowStatus(
                id,
                acceptance.digest(),
                Instant.ofEpochMilli(acceptance.millis()),
                progress.state(entry.active()),
                steps(definition, acceptance.registration(), progress, batches));
    }

    /// {@return what happened to a workflow, or null if no workflow of these objects has this identifier} It
    /// stays readable once the workflow is over and after the stop of every member, as [#status].
    ///
    /// @throws LegioException if the voters or the maps do not answer: call again
    public WorkflowHistory history(String id) {
        return conductors.history(id, this::mine);
    }

    private Member self() {
        return provider.host().membership().self();
    }

    private boolean mine(Entry entry) {
        return entry != null && Acceptance.of(entry).objects().equals(objects);
    }

    static List<WorkflowStatus.Step> steps(
            Definition definition, String registration, Progress progress, ParentBatches batches) {
        var keys = definition.keys();
        var steps = new ArrayList<WorkflowStatus.Step>();
        // Step whose failure blocks each step that failed or is blocked.
        var culprits = new HashMap<String, String>();
        for (var task : Progress.tasks(definition)) {
            var step = progress.steps().get(steps.size());
            String name = task.name();
            String id = BatchSteps.child(definition.id(), name, keys.get(name), registration);
            boolean batched = task instanceof Definition.BatchStep;
            boolean exported = task instanceof Definition.ExportStep;
            String child = batched ? id : null;
            if (exported) child = ExportSteps.writeId(definition.id(), name, keys.get(name));
            long attempts = step.attempts();
            String error = step.error();
            switch (step.state()) {
                case PENDING -> child = null;
                case RUNNING -> {
                    var batch = batched ? batches.child(id) : null;
                    if (batch != null) attempts = batch.attempts();
                    if (!batched) attempts = batches.attempts(id);
                }
                case FAILED -> culprits.put(name, name);
                case BLOCKED -> {
                    String culprit = task.dependsOn().stream()
                            .map(culprits::get)
                            .filter(java.util.Objects::nonNull)
                            .findFirst()
                            .orElseThrow();
                    culprits.put(name, culprit);
                    child = null;
                    error = "Step '" + culprit + "' failed";
                }
                case CANCELLED -> {
                    if (attempts == 0) child = null;
                    else if (exported) error = "It had started: its destination can have received all of it";
                }
                case SUCCEEDED -> {}
            }
            String output = step.state() == StepState.SUCCEEDED && !exported ? batches.output(id) : null;
            steps.add(new WorkflowStatus.Step(name, step.state(), child, attempts, error, output));
        }
        return steps;
    }

    /// Stops a workflow for good. The cancellation is on the disk of a majority of the voters when this method
    /// returns. The steps in progress then stop, even if every member stops meanwhile: the state goes from
    /// `CANCELLING` to `CANCELLED`. An index being computed may still end, and what a task did elsewhere stays.
    /// An export in progress is not undone: if its destination was already receiving it, it can end there in the
    /// seconds that follow.
    ///
    /// @return true if the workflow is cancelled, by this call or an earlier one. False if it ended before, or
    ///     if no workflow of these objects has this identifier
    /// @throws UnknownOutcomeException if the cancellation may be recorded: call again
    /// @throws LegioException if the voters do not answer: call again
    public boolean cancel(String id) {
        while (true) {
            var entry = registry.read(id);
            if (!mine(entry)) return false;
            var progress = Progress.decode(entry.checkpoint());
            if (progress.cancelled()) return true;
            if (!entry.active()) return false;
            conductors.launching(id);
            try {
                Entry claimed;
                try {
                    // A new mandate, so that the former conductor starts nothing more.
                    var history =
                            progress.history().cancelled(self(), local.clock().millis());
                    claimed = registry.claim(
                            entry, progress.asCancelled().with(history).encode());
                } catch (LegioException lost) {
                    throw new UnknownOutcomeException(
                            "Workflow " + id + " may be cancelled; ask again (" + lost.getMessage() + ")", lost);
                }
                if (claimed == null) continue; // the conductor decided something meanwhile
                try {
                    conductors.launch(claimed, conductors.load(id, Acceptance.of(claimed), true));
                } catch (LegioException unavailable) {
                    // The next scan tries again. The cancellation is recorded.
                }
                return true;
            } finally {
                conductors.launched(id);
            }
        }
    }

    // --- forgetting

    /// Deletes a workflow that succeeded, failed or was cancelled: its state, its definition, the batches of
    /// its steps, the maps given by [WorkflowStatus.Step#output] and their frozen copies. Copy first the
    /// outputs to keep. The next [DurableBatches#clean] deletes the code and the inputs nothing else uses.
    ///
    /// The identifier can then serve again, with any definition, and every step is computed again. A destination
    /// forgets nothing: an export with the same step, code, inputs and parameters keeps its identifier, so its
    /// destination takes no row a second time.
    ///
    /// A call cut in the middle leaves the workflow unknown to [#status]. Call again, from any member, to delete
    /// the rest: [#submit] does it too, before it accepts the identifier again. It also erases what a submission
    /// cut before its receipt, or a restored backup, left under this identifier.
    ///
    /// @return false if there was nothing under this identifier in these objects
    /// @throws IllegalStateException if the workflow is not over: [cancel][#cancel] it first, and wait for its end
    /// @throws LegioException if the voters or the maps do not answer: call again
    public boolean forget(String id) throws InterruptedException {
        var batches = conductors.batches(id, objects);
        for (boolean deleted = false; ; ) {
            var asked = batches.end();
            var entry = registry.read(id);
            if (!mine(entry)) {
                if (asked == null) return deleted;
                var ended = batches.ended(asked);
                if (ended == null) continue; // a submission or another call came between
                erase(id, batches, ended);
                return true;
            }
            String current = Acceptance.of(entry).registration();
            boolean same = asked != null && current.equals(asked.name());
            if (!same && asked != null) {
                var known = batches.registration();
                // Another call forgot this one, and the identifier serves again since.
                if (known != null && known.name().equals(current)) return true;
            }
            if (entry.active()) {
                // A submission registers before it records. Once the maps answer, a record without its
                // registration therefore never gave a receipt, or lost what it needs to go on.
                boolean serving = conductors.serving();
                boolean stands = batches.under(current).lasts();
                if (stands || !serving) {
                    if (asked != null) batches.reopen(asked);
                    if (stands) throw new IllegalStateException("Workflow " + id + " is not over: cancel it first");
                    throw new LegioException("Workflow " + id + " cannot be read while maps are missing: call again");
                }
            }
            deleted |= registry.forget(entry);
        }
    }

    /// @param registration over, and without a record any more
    private static void erase(String id, ParentBatches batches, ParentBatches.Registration registration)
            throws InterruptedException {
        for (String digest : registration.definitions()) {
            byte[] bytes;
            try {
                bytes = batches.definition(digest);
            } catch (MissingArtifactException gone) {
                continue; // it goes after what its steps left
            }
            if (WorkflowSource.is(bytes)) continue;
            var definition = Definition.decode(bytes);
            var keys = definition.keys();
            for (var step : Progress.tasks(definition)) {
                batches.erase(BatchSteps.child(id, step.name(), keys.get(step.name()), registration.name()));
            }
        }
        batches.forgotten(registration);
    }
}
