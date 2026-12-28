package io.fginc.legio.dataset;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.dataset.api.BroadcastTooLarge;
import io.fginc.legio.dataset.api.DatasetEngine.JobInfo;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobResult;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.Serializer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/// Coordination is independent of the primary owning the plan. Any Dataset member can
/// discover work. Only a successful registry decision permits dispatch or publication.
final class RecoverableJobs {
    private static final System.Logger LOG = System.getLogger(RecoverableJobs.class.getName());
    private final DatasetService service;
    private final Mandates mandates;
    private final EngineHost.Maps maps;
    private final Serializer format;
    private final ConcurrentMap<String, JobCoordinator> coordinators;
    private final Set<CompletableFuture<JobResult>> observers = ConcurrentHashMap.newKeySet();

    RecoverableJobs(
            DatasetService service,
            EngineHost.Registry registry,
            EngineHost.Maps maps,
            Serializer format,
            ConcurrentMap<String, JobCoordinator> coordinators) {
        this.service = service;
        this.mandates = new Mandates(registry, service.self().uuid());
        this.maps = maps;
        this.format = format;
        this.coordinators = coordinators;
    }

    static boolean managed(String id) {
        return id.startsWith("resume.");
    }

    private static String reference(String id, byte[] plan) {
        try {
            return id + "/"
                    + HexFormat.of()
                            .formatHex(MessageDigest.getInstance("SHA-256").digest(plan));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    CompletableFuture<JobResult> submit(String id, JobPlan plan) {
        accept(id, plan);
        return observer(id, plan);
    }

    void accept(String id, JobPlan plan) {
        byte[] bytes = plan.encode();
        String ref = reference(id, bytes);
        Entry current = mandates.read(id);
        if (current == null) {
            // Attaching to an existing mandate needs no new executor, even after the last reader left.
            service.validate(plan);
            // Concurrent proposals with different plans cannot overwrite each other's bytes.
            maps.set(DatasetService.PLANS, service.key(ref), format.toBytes(bytes), true);
            long now = service.clock().millis();
            JobState initial = JobState.start(service.self().uuid(), "1", now + DatasetService.LEASE.toMillis(), now);
            current = mandates.create(id, ref, initial.encode());
            if (current != null) launch(current, plan, initial);
            else current = mandates.read(id);
        }
        if (!current.plan().equals(ref)) throw new IllegalArgumentException("Different plan for dataset job " + id);
    }

    // Reading a decision must never propose a new plan, even if an observer is misrouted.
    CompletableFuture<JobResult> observeAccepted(String id, JobPlan plan) {
        Entry current = mandates.read(id);
        if (current == null || !current.plan().equals(reference(id, plan.encode())))
            throw new IllegalArgumentException("No matching accepted Dataset job " + id);
        return observer(id, plan);
    }

    private CompletableFuture<JobResult> observer(String id, JobPlan plan) {
        var future = new CompletableFuture<JobResult>();
        observers.add(future);
        future.whenComplete((v, e) -> observers.remove(future));
        if (!service.running()) future.completeExceptionally(new LegioException("Legio node is stopped"));
        else service.scheduler().execute("dataset-observer", () -> observe(id, plan, future));
        return future;
    }

    void start() {
        service.scheduler().repeat(Duration.ofSeconds(1), this::scan);
        service.scheduler().repeat(Duration.ofMinutes(1), this::sweep);
    }

    void stop() {
        observers.forEach(future -> future.completeExceptionally(new LegioException("Legio node is stopped")));
    }

    // The primaries may have no engine. One worker scans only reserved keys, never
    // values. Concurrent sweeps are safe because a terminal decision cannot change.
    private void sweep() {
        var workers = service.view().workers();
        if (!service.available() || workers.isEmpty() || !workers.getFirst().equals(service.self())) return;
        try {
            var entries = new java.util.HashMap<String, Entry>();
            for (byte[] key : maps.keys(DatasetService.PLANS)) {
                String ref = (String) format.fromBytes(key);
                int separator = ref.lastIndexOf('/');
                if (separator <= 0 || !managed(ref)) continue;
                Entry entry = entries.computeIfAbsent(ref.substring(0, separator), mandates::read);
                // Without a decision a submission can still be in flight.
                if (entry != null && !ref.equals(entry.plan())) maps.delete(DatasetService.PLANS, key);
            }
            var completed = new java.util.HashMap<String, JobState>();
            service.results().sweep(true, (id, partition, run) -> {
                Entry entry = entries.computeIfAbsent(id, mandates::read);
                if (entry == null || entry.active()) return true;
                JobState state = completed.computeIfAbsent(id, ignored -> JobState.decode(entry.checkpoint()));
                return state.status() == JobState.Status.SUCCEEDED
                        && state.done().values().stream()
                                .map(parts -> parts.get(partition))
                                .anyMatch(task -> task != null
                                        && task.result() != null
                                        && task.result().run() == run);
            });
        } catch (RuntimeException unavailable) {
            LOG.log(System.Logger.Level.DEBUG, "Dataset cleanup deferred");
        }
    }

    private void scan() {
        if (!service.available()) return;
        try {
            for (String id : mandates.ids(true)) {
                if (coordinators.containsKey(id)) continue;
                try {
                    inspect(id);
                } catch (RuntimeException unavailable) {
                    LOG.log(System.Logger.Level.DEBUG, "Recovery deferred for " + id);
                }
            }
        } catch (RuntimeException unavailable) {
            LOG.log(System.Logger.Level.DEBUG, "Registry unavailable");
        }
    }

    private void inspect(String id) {
        Entry previous = mandates.read(id);
        if (!previous.active()) return;
        JobState state = JobState.decode(previous.checkpoint());
        long now = service.clock().millis();
        if (service.view().contains(previous.owner()) && now <= state.leaseUntil()) return;
        JobPlan plan = load(previous);
        if (plan == null || !service.available()) return;
        var next = state.withOwner(
                service.self().uuid(),
                Long.toString(Math.incrementExact(previous.mandate())),
                now + DatasetService.LEASE.toMillis(),
                now);
        Entry claimed = mandates.claim(previous, next.encode());
        if (claimed != null) launch(claimed, plan, next);
    }

    private void launch(Entry entry, JobPlan plan, JobState state) {
        if (!service.available()) return;
        var coordinator = new JobCoordinator(service, entry.id(), plan, state, entry.checkpoint());
        if (coordinators.putIfAbsent(entry.id(), coordinator) != null) return;
        coordinator.future().whenComplete((v, e) -> coordinators.remove(entry.id(), coordinator));
        service.scheduler().execute("dataset-recovery", () -> coordinator.resume(mandates, entry));
    }

    private void observe(String id, JobPlan plan, CompletableFuture<JobResult> future) {
        try {
            while (!future.isDone() && service.running()) {
                try {
                    Entry entry = mandates.read(id);
                    if (!entry.active()) {
                        JobState state = JobState.decode(entry.checkpoint());
                        if (state.status() == JobState.Status.FAILED) {
                            future.completeExceptionally(BroadcastTooLarge.failure(state.error(), state.errorBytes()));
                            return;
                        }
                        JobResult result =
                                JobCoordinator.result(id, plan, state.done(), service.results(), new ArrayList<>());
                        if (result != null) {
                            future.complete(result);
                            return;
                        }
                    }
                } catch (LegioException unavailable) {
                    LOG.log(System.Logger.Level.DEBUG, "Waiting for dataset job " + id);
                }
                service.scheduler().sleep(Duration.ofMillis(500));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            future.completeExceptionally(new LegioException("Interrupted", interrupted));
        } catch (RuntimeException error) {
            future.completeExceptionally(error);
        }
    }

    byte[] state(String id) {
        Entry entry = mandates.read(id);
        return entry == null ? null : entry.checkpoint();
    }

    JobPlan plan(String id) {
        Entry entry = mandates.read(id);
        return entry == null ? null : load(entry);
    }

    private JobPlan load(Entry entry) {
        byte[] value = maps.get(DatasetService.PLANS, service.key(entry.plan()));
        if (value == null) return null;
        byte[] bytes = (byte[]) format.fromBytes(value);
        return reference(entry.id(), bytes).equals(entry.plan()) ? JobPlan.decode(bytes) : null;
    }

    void addJobs(List<JobInfo> jobs) {
        for (String id : mandates.ids(false)) {
            var job = service.job(id);
            if (job != null) jobs.add(job);
        }
    }
}
