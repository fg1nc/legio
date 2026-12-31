package io.fginc.legio.batch;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.JobReceipt;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.JobRefusedException.Reason;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Mandatum;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.batch.internal.BatchLog;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.batch.internal.DiskAnswer;
import io.fginc.legio.batch.protocol.ParentBatches;
import io.fginc.legio.compute.protocol.DurableJobs;
import io.fginc.legio.compute.protocol.DurableJobs.Decision;
import io.fginc.legio.coordination.Mandates;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/// The durable batches of one store of frozen objects. Each has a decision in the registry, a copy of it
/// with the frozen objects, and a job in memory that a stop of the cluster erases.
final class Catalog {
    private static final System.Logger LOG = System.getLogger(DurableBatches.class.getName());
    private static final String KEY = "durable/";
    /// Looks at a batch being cancelled, before giving up.
    private static final int STOPS = 100;
    private static final int STOP_MILLIS = 100;

    private final LegioNode node;
    private final MemberContext local;
    private final String objects;
    private final ObjectStore store;
    private final Mandates registry;
    private final DurableJobs jobs;
    private final BatchLog log;

    Catalog(LegioNode node, String objects, ObjectStore store) {
        this(node, objects, store, MemberContext.of(node).engine(DurableJobs.class));
    }

    Catalog(LegioNode node, String objects, ObjectStore store, DurableJobs jobs) {
        this.node = node;
        this.objects = objects;
        this.store = store;
        local = MemberContext.of(node);
        registry = local.engine(BatchProvider.class).mandates();
        this.jobs = jobs;
        log = BatchLog.of(node, objects);
    }

    static String key(String id) {
        return KEY + id;
    }

    static String id(String key) {
        return key.substring(KEY.length());
    }

    /// The immutable part of the decision.
    ///
    /// @param digest plan of the batch
    /// @param environment versions that compute it
    /// @param submitter member that keeps the rights of the submitter, or [Parent#owner]
    /// @param objects map of the frozen objects
    record Acceptance(String digest, long millis, String environment, String submitter, String objects) {
        String encode() {
            return String.join("\n", digest, Long.toString(millis), environment, submitter, objects);
        }

        static Acceptance decode(String plan) {
            String[] parts = plan.split("\n", 5);
            return new Acceptance(parts[0], Long.parseLong(parts[1]), parts[2], parts[3], parts[4]);
        }
    }

    // --- acceptance

    /// @param owner parent that owns the batch, as [Parent#owner] gives it, or null when this member submits it
    JobReceipt accept(String id, Plan plan, String digest, String owner) {
        Mandates.Entry entry;
        try {
            entry = registry.read(key(id));
        } catch (LegioException unavailable) {
            throw new JobRefusedException(id, Reason.UNAVAILABLE, "no majority of the voters", unavailable);
        }
        try {
            // Sent again after a restoration: it goes on from the archive, unless it was being forgotten.
            if (entry == null && log.asked(id) != Decision.REMOVE) entry = restored(id);
        } catch (LegioException lost) {
            throw unknown(id, lost);
        }
        if (entry == null && jobs.state(id) != null) {
            throw new JobRefusedException(id, Reason.CONFLICT, "another job uses this identifier", null);
        }
        boolean created = false;
        if (entry == null) {
            String submitter = owner == null ? local.self().uuid() : owner;
            var offered = new Acceptance(digest, local.clock().millis(), DiskAnswer.running(), submitter, objects);
            try {
                entry = registry.create(
                        key(id), offered.encode(), Manifest.first(plan).encode());
                created = entry != null;
                if (entry == null) entry = registry.read(key(id));
            } catch (LegioException lost) {
                throw unknown(id, lost);
            }
            if (entry == null) throw new JobRefusedException(id, Reason.UNAVAILABLE, "deleted meanwhile", null);
        }
        var acceptance = Acceptance.decode(entry.plan());
        // The same definition does not lend its batch: a parent only gets its own, nobody else gets a parent's.
        if (owner == null ? Parent.owns(acceptance.submitter()) : !owner.equals(acceptance.submitter())) {
            throw new JobRefusedException(id, Reason.CONFLICT, "this identifier belongs to someone else", null);
        }
        if (!acceptance.digest().equals(digest) || !acceptance.objects().equals(objects)) {
            throw new JobRefusedException(id, Reason.CONFLICT, "this identifier has another definition", null);
        }
        if (entry.active() && !acceptance.environment().equals(DiskAnswer.running())) {
            throw new JobRefusedException(
                    id,
                    Reason.UNAVAILABLE,
                    "accepted with " + acceptance.environment() + ", this member runs " + DiskAnswer.running()
                            + ": finish it with the former version, or submit it under another identifier",
                    null);
        }
        try {
            log.accept(id, entry.plan());
            var asked = log.asked(id);
            // A parent cancels for good, even before a former coordinator submits.
            if (owner != null && asked == Decision.CANCEL) return receipt(id, acceptance, created);
            boolean paused = asked == Decision.PAUSE;
            boolean lost = jobs.state(id) == null;
            // Read before asking again, which erases what was asked. A batch just created may have an execution
            // too: a member that put it back meanwhile recorded the one its job carries.
            boolean continues = !lost || interrupted(id, asked);
            if (!paused && lost) {
                // Asked again: neither a former cancellation nor the attempts already made hold it back.
                // For a parent, nothing to erase means nothing to write: it may be cancelling right now.
                if (owner == null || asked != Decision.RUN) log.ask(id, Decision.RUN);
                if (!created && entry.active())
                    registry.claim(entry, Manifest.of(entry).renewed().encode());
            }
            // A finished batch submitted again after its job was removed only publishes its results again.
            submit(id, plan, acceptance, paused, execution(id, continues));
            stopIfCancelled(id, acceptance);
        } catch (LegioException lost) {
            if (lost instanceof JobRefusedException refused && refused.reason() == Reason.CONFLICT) throw refused;
            throw unknown(id, lost);
        }
        return receipt(id, acceptance, created);
    }

    private static JobReceipt receipt(String id, Acceptance acceptance, boolean created) {
        return new JobReceipt(id, acceptance.digest(), Instant.ofEpochMilli(acceptance.millis()), created);
    }

    private static UnknownOutcomeException unknown(String id, LegioException cause) {
        return new UnknownOutcomeException(
                "Durable batch " + id + " may have been accepted; send it again (" + cause.getMessage() + ")", cause);
    }

    /// Whether the job that disappeared stopped with the processes, before any outcome: it was neither
    /// cancelled, removed nor finished. Its execution then goes on.
    private boolean interrupted(String id, Decision asked) {
        if (asked == Decision.CANCEL || asked == Decision.REMOVE) return false;
        var progress = log.progress(id);
        return progress == null || !progress.finished();
    }

    /// The execution the next job of the batch carries, recorded with the frozen objects before the job
    /// exists, so that the stop of every member does not lose it.
    ///
    /// @param continues whether the job goes on with the execution recorded before, announced unless its
    ///     job never existed. Otherwise the job opens a new execution, announced when its job is created
    private DurableJobs.Execution execution(String id, boolean continues) {
        UUID known = log.execution(id);
        if (continues && known != null) return new DurableJobs.Execution(known, log.announced(id, known));
        return new DurableJobs.Execution(log.execution(id, known, UUID.fromString(local.newId())), false);
    }

    /// Of the members that create the job at the same time, only the one that succeeds announces it.
    private JobReceipt submit(
            String id, Plan plan, Acceptance acceptance, boolean paused, DurableJobs.Execution execution) {
        var receipt = jobs.submit(id, definition(id, plan, acceptance), acceptance.submitter(), paused, execution);
        if (!execution.announced()) {
            try {
                log.announce(id, execution.id());
            } catch (LegioException unavailable) {
                // The job exists. At worst, its submission is announced again after the stop of every member.
                LOG.log(
                        System.Logger.Level.DEBUG,
                        "Announcement of batch " + id + " not recorded: " + unavailable.getMessage());
            }
        }
        return receipt;
    }

    /// The same bytes on every member, so that a batch put back and one submitted again are the same job.
    private JobDefinition definition(String id, Plan plan, Acceptance acceptance) {
        var steps = new Coordinated<>(
                plan.start(),
                plan.end(),
                new Plan.Frozen<>(objects, acceptance.digest(), acceptance.environment()),
                plan.credits(),
                plan.output(),
                ObjectStore.pages(objects, id));
        return new JobDefinition(
                new Accepted(key(id)),
                List.of(steps),
                Set.copyOf(plan.readers()),
                Set.copyOf(plan.controllers()),
                plan.retention());
    }

    /// Names the decision the batch must find, whichever member runs it.
    private record Accepted(String key) implements Mandatum<String> {
        @Override
        public String call(TaskContext context) {
            return key;
        }
    }

    // --- restart

    /// Puts back the jobs that disappeared with the processes, for every store of the cluster.
    /// @throws LegioException if the registry or the maps do not answer yet: call again
    static void resume(LegioNode node) {
        var local = MemberContext.of(node);
        var registry = local.engine(BatchProvider.class).mandates();
        var jobs = local.engine(DurableJobs.class);
        for (String key : registry.ids(false)) {
            if (!key.startsWith(KEY) || jobs.state(id(key)) != null) continue;
            var entry = registry.read(key);
            if (entry == null) continue;
            String objects = Acceptance.decode(entry.plan()).objects();
            try {
                new Catalog(node, objects, new ObjectStore(node, objects)).restart(id(key));
            } catch (MissingArtifactException missing) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Durable batch " + id(key) + " cannot resume: " + missing.getMessage());
            }
        }
    }

    /// Call it after finding no job: whoever removes one records it first.
    /// @return whether the batch goes on
    private boolean restart(String id) {
        var asked = log.asked(id);
        if (asked == Decision.CANCEL || asked == Decision.REMOVE) return false;
        var progress = log.progress(id);
        if (progress != null && progress.finished()) return false;
        // Read after what was asked, which is the last thing erased from a forgotten batch.
        var entry = registry.read(key(id));
        if (entry == null) return false;
        var acceptance = Acceptance.decode(entry.plan());
        var plan = Plan.decode(store.get(Plan.KIND, acceptance.digest()));
        log.accept(id, entry.plan());
        boolean paused = asked == Decision.PAUSE;
        boolean created =
                submit(id, plan, acceptance, paused, execution(id, true)).created();
        stopIfCancelled(id, acceptance);
        if (created) {
            LOG.log(System.Logger.Level.INFO, "Durable batch " + id + (paused ? " is back, paused" : " resumes"));
        }
        return true;
    }

    /// Writes in the registry the decisions a restored archive has and this cluster never took.
    List<String> recover() {
        return log.ids().stream().filter(this::recover).toList();
    }

    /// Gives a job back to a batch without one, that the registry or a restored archive knows.
    /// @return whether it needed one
    boolean recover(String id) {
        if (registry.read(key(id)) == null && restored(id) == null) return false;
        return jobs.state(id) == null && restart(id);
    }

    /// {@return the record made again from what a restored archive says of the batch, or null if it says
    /// nothing}
    private Mandates.Entry restored(String id) {
        String accepted = log.acceptance(id);
        if (accepted == null) return null;
        var progress = log.progress(id);
        var root = progress == null
                ? Manifest.first(Plan.decode(
                        store.get(Plan.KIND, Acceptance.decode(accepted).digest())))
                : Manifest.decode(progress.root()).renewed();
        registry.create(key(id), accepted, root.encode());
        return registry.read(key(id));
    }

    // --- batches of a parent

    /// {@return the acceptance of a batch of `owner`, or null if the batch is unknown}
    /// @throws SecurityException if it belongs to someone else
    private Acceptance owned(String id, String owner) {
        var entry = registry.read(key(id));
        String accepted = entry == null ? log.acceptance(id) : entry.plan();
        if (accepted == null) return null;
        var acceptance = Acceptance.decode(accepted);
        if (!acceptance.submitter().equals(owner) || !acceptance.objects().equals(objects)) {
            throw new SecurityException("Batch " + id + " belongs to someone else");
        }
        return acceptance;
    }

    /// The decision is on disk first. Whoever starts the job then reads it, and this call then reads whether
    /// a job started: one of the two sees the other.
    ///
    /// @return false if the batch finished or failed first. A failed one does not start again either
    boolean cancel(String id, String owner) {
        while (true) {
            var acceptance = owned(id, owner);
            if (jobs.state(id) != null) {
                if (acceptance == null && owned(id, owner) == null) {
                    throw new SecurityException("Another job uses the identifier " + id);
                }
                if (jobs.cancel(id, owner)) return true;
                var state = jobs.state(id);
                // The stop of every member erases the failure: nothing would then hold the batch back.
                if (state == State.FAILED) log.ask(id, Decision.CANCEL);
                if (state != null) return false;
                continue; // its copies were lost meanwhile
            }
            if (acceptance != null) {
                var progress = log.progress(id);
                if (progress != null && progress.finished()) return false;
            }
            log.ask(id, Decision.CANCEL);
            if (jobs.state(id) == null) return true;
        }
    }

    /// Call it after giving a job back to a batch, which a parent may have cancelled when there was none.
    private void stopIfCancelled(String id, Acceptance acceptance) {
        if (Parent.owns(acceptance.submitter()) && log.asked(id) == Decision.CANCEL) {
            jobs.cancel(id, acceptance.submitter());
        }
    }

    /// {@return what is on disk about a batch of `owner`, completed by its job when there is one, or null if
    /// the batch is unknown}
    ParentBatches.Child child(String id, String owner) {
        var acceptance = owned(id, owner);
        if (acceptance == null) return null;
        var status = jobs.status(id, owner);
        var progress = log.progress(id);
        var plan = plan(acceptance);
        // Read last: what the job says is over, the registry has already counted.
        var root = root(id, plan, progress);
        return new ParentBatches.Child(
                id,
                status == null ? withoutJob(id, progress) : lasting(status.state()),
                status == null ? null : status.error(),
                plan.start(),
                plan.end(),
                root.next() - plan.start(),
                root.counts().failed(),
                root.counts().attempts(),
                plan.output());
    }

    /// The committed prefix, from the registry or else from what the disk says of it.
    private Manifest root(String id, Plan plan, BatchLog.Progress progress) {
        var entry = registry.read(key(id));
        if (entry != null) return Manifest.of(entry);
        return progress != null ? Manifest.decode(progress.root()) : Manifest.first(plan);
    }

    /// {@return the last committed prefix of a batch of `owner`, or null if the batch is unknown}
    Manifest root(String id, String owner) {
        var acceptance = owned(id, owner);
        return acceptance == null ? null : root(id, plan(acceptance), log.progress(id));
    }

    /// {@return the plan of a batch of `owner`, or null if the batch is unknown}
    Plan plan(String id, String owner) {
        var acceptance = owned(id, owner);
        return acceptance == null ? null : plan(acceptance);
    }

    private Plan plan(Acceptance acceptance) {
        return Plan.decode(store.get(Plan.KIND, acceptance.digest()));
    }

    /// The retention of the job limits its reference to the results, not the results.
    private static State lasting(State state) {
        return state == State.EXPIRED ? State.SUCCEEDED : state;
    }

    private State withoutJob(String id, BatchLog.Progress progress) {
        if (progress != null && progress.finished()) return State.SUCCEEDED;
        return switch (log.asked(id)) {
            case CANCEL, REMOVE -> State.CANCELLED;
            case PAUSE -> State.SUSPENDED;
            case RUN -> State.WAITING;
        };
    }

    // --- cleaning

    /// @param who member, or parent, whose rights to use
    boolean forget(String id, String who) {
        var entry = registry.read(key(id));
        String accepted = entry == null ? log.acceptance(id) : entry.plan();
        if (accepted == null) {
            // What a parent cancelled before submitting it, or the last trace of an interrupted call.
            if (Parent.owns(who) && log.asked(id) != Decision.RUN) log.ask(id, Decision.RUN);
            return false;
        }
        var acceptance = Acceptance.decode(accepted);
        if (!acceptance.objects().equals(objects)) {
            throw new IllegalArgumentException("Batch " + id + " belongs to '" + acceptance.objects() + "'");
        }
        requireControl(id, acceptance, who);
        var state = jobs.state(id);
        var progress = log.progress(id);
        var asked = log.asked(id);
        boolean over = state != null
                ? state.terminal()
                : asked == Decision.CANCEL || asked == Decision.REMOVE || progress != null && progress.finished();
        if (!over) throw new IllegalStateException("Batch " + id + " is not over: cancel it first");

        // From here on nothing restarts it, and a call interrupted halfway can be repeated.
        log.ask(id, Decision.REMOVE);
        if (state != null) jobs.remove(id, who);
        while (entry != null && !registry.forget(entry)) entry = registry.read(key(id));
        erasePages(id);
        log.erase(id);
        return true;
    }

    /// Undoes what a coordinator wrote for a batch of a parent forgotten meanwhile. Whoever forgets a batch
    /// deletes its decision before its maps: one of the two sees the other.
    static void undoLate(LegioNode node, String objects, String id, String output) {
        if (!output.startsWith(ObjectStore.outputs(objects))) return;
        // The cancellation of the job interrupts its thread.
        boolean interrupted = Thread.interrupted();
        try {
            var catalog = new Catalog(node, objects, new ObjectStore(node, objects));
            if (catalog.registry.read(key(id)) != null) return;
            catalog.erasePages(id);
            catalog.store.erase(output);
            catalog.log.erase(id);
        } catch (RuntimeException unavailable) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    "Late writes of batch " + id + " may remain: " + unavailable.getMessage());
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private void erasePages(String id) {
        node.<String, byte[]>memberMap(ObjectStore.pages(objects, id))
                .withConsistency(Consistency.QUORUM)
                .clear();
    }

    /// Forgets a batch of a parent, stopped first if it is not over.
    /// @throws SecurityException if it belongs to someone else
    void erase(String id, String owner) throws InterruptedException {
        for (int turn = 1; ; turn++) {
            try {
                forget(id, owner);
                return;
            } catch (IllegalStateException running) {
                if (turn == STOPS) throw new LegioException("Batch " + id + " does not stop: try again", running);
                cancel(id, owner);
            }
            Thread.sleep(STOP_MILLIS);
        }
    }

    private void requireControl(String id, Acceptance acceptance, String who) {
        if (acceptance.submitter().equals(who)) return;
        var plan = Plan.decode(store.get(Plan.KIND, acceptance.digest()));
        if (!plan.controllers().contains(who)) throw new SecurityException("Member cannot control batch " + id);
    }

    List<String> clean(long limit) {
        return store.clean(limit, () -> used(null));
    }

    /// Objects the known batches need and those a parent keeps, by key. Fails rather than forget one.
    /// @param except as in [ObjectStore#kept]
    Set<String> used(String except) {
        var digests = new TreeSet<String>();
        for (String key : registry.ids(false)) {
            if (!key.startsWith(KEY)) continue;
            var entry = registry.read(key);
            if (entry == null) continue;
            var acceptance = Acceptance.decode(entry.plan());
            if (acceptance.objects().equals(objects)) digests.add(acceptance.digest());
        }
        // Batches of a restored archive, not in the registry yet.
        for (String id : log.ids()) {
            String accepted = log.acceptance(id);
            if (accepted != null) digests.add(Acceptance.decode(accepted).digest());
        }
        var used = new TreeSet<>(store.kept(except));
        for (String digest : digests) {
            var plan = Plan.decode(store.get(Plan.KIND, digest));
            used.add(Plan.KIND + "/" + digest);
            used.add(Plan.CODE + "/" + plan.code());
            for (var source : plan.sources().values()) used.add(ObjectStore.key(source.name()));
        }
        return used;
    }
}
