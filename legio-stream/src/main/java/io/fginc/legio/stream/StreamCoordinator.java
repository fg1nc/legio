package io.fginc.legio.stream;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.protocol.Message;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.StreamMessages.Assigned;
import io.fginc.legio.stream.StreamMessages.Deploy;
import io.fginc.legio.stream.StreamMessages.Report;
import io.fginc.legio.stream.api.StreamRuntime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Coordinates one stream job from this member: deploys its subtasks, watches them and their
 * members, deploys them again when one fails or its member leaves, and records the job's end.
 *
 * <p><b>Ownership.</b> Every write of the job's state is a compare-and-set on the state written
 * before, and the coordinator renews its lease every {@link #TICK}: when another member took the job
 * over, or the job was cancelled, the write fails and this coordinator stops. A member that takes a
 * job over always deploys it again, as a new generation, from the last complete checkpoint.
 *
 * <p><b>Failures.</b> A member that leaves only causes a new deployment. A subtask failing on the
 * application's code does too, after {@link #BACKOFF}; after {@link #MAX_RESTARTS} such failures in a
 * row (none for {@link #STABLE} between two), the job fails.
 */
final class StreamCoordinator {

    private static final System.Logger LOG = System.getLogger(StreamCoordinator.class.getName());

    /** How often the coordinator looks at its job and renews its lease. */
    static final Duration TICK = Duration.ofSeconds(1);

    /** Pause before deploying again after a failure of the application's code. */
    static final Duration BACKOFF = Duration.ofSeconds(1);

    /** Failures of the application's code in a row after which the job fails. */
    static final int MAX_RESTARTS = 5;

    /** How long a job must run without failure for its failures to count from zero again. */
    static final Duration STABLE = Duration.ofMinutes(1);

    private final StreamService service;
    private final String id;
    private final CompletableFuture<Void> ended = new CompletableFuture<>();
    private final ConcurrentLinkedQueue<Report> reports = new ConcurrentLinkedQueue<>();
    private final AtomicReference<CompletableFuture<Void>> waiting = new AtomicReference<>();
    private final Set<Long> finished = new HashSet<>();

    private volatile boolean stopped;
    private StreamJobState state;
    /** The state as last written: the value every compare-and-set expects. */
    private byte[] written;

    private byte[] plan;
    private long lastFailure;
    private boolean redeploy;

    StreamCoordinator(StreamService service, String id) {
        this.service = service;
        this.id = id;
    }

    /** Completes when this coordinator stops coordinating, whatever the reason. */
    CompletableFuture<Void> ended() {
        return ended;
    }

    /** This node stops: the job goes on elsewhere once this member is gone. */
    void stop() {
        stopped = true;
        wake();
    }

    void wake() {
        CompletableFuture<Void> w = waiting.getAndSet(null);
        if (w != null) {
            w.complete(null);
        }
    }

    /** A subtask ended or failed. */
    void report(Report report) {
        reports.add(report);
        wake();
    }

    /** Records a new job, then coordinates it; {@code recorded} completes once it is recorded. */
    void submit(String name, byte[] plan, int parallelism, CompletableFuture<Void> recorded) {
        try {
            this.plan = plan;
            StreamRuntime runtime = service.runtime();
            var description = runtime.describe(plan);
            var required = description.requirements();
            List<Member> members = service.membership().workers(required);
            if (members.isEmpty()) throw new LegioException(unavailable(name, required));
            int operators = description.operators();
            List<StreamRuntime.Split> splits;
            try {
                splits = runtime.splits(plan);
            } catch (Exception e) {
                throw new LegioException("Cannot list the splits of the stream's source: " + e, e);
            }
            int p = parallelism == 0 ? members.size() : parallelism;
            int[] par = new int[operators];
            par[0] = Math.max(1, Math.min(splits.size(), p));
            for (int i = 1; i < operators; i++) {
                par[i] = p;
            }
            long now = service.clock().millis();
            StreamJobState start = StreamJobState.start(
                    name,
                    service.self().uuid(),
                    service.newToken(null),
                    now + StreamService.LEASE.toMillis(),
                    now,
                    required,
                    par,
                    service.checkpointInterval(),
                    service.checkpointTimeout());
            byte[] bytes = start.encode();
            if (!service.createState(
                    id, bytes, plan, KeptSplits.none().merge(splits).kept())) {
                throw new IllegalArgumentException("A stream job with id " + id + " exists");
            }
            state = start;
            written = bytes;
            recorded.complete(null);
            LOG.log(System.Logger.Level.INFO, () -> "Stream job " + id + " (" + name + ") started");
            deploy(splits);
            loop();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            recorded.completeExceptionally(new LegioException("Interrupted", e));
        } catch (Lost lost) {
            LOG.log(System.Logger.Level.DEBUG, () -> "Stream job " + id + " is coordinated elsewhere now");
        } catch (RuntimeException e) {
            if (!recorded.isDone()) {
                recorded.completeExceptionally(e);
            } else if (service.running()) {
                LOG.log(System.Logger.Level.WARNING, "Stream job " + id + " stopped on this member", e);
            }
        } finally {
            ended.complete(null);
        }
    }

    private static String unavailable(String name, Set<Capability> requirements) {
        return "No stream worker for " + name + " with all required capabilities "
                + requirements.stream()
                        .map(c -> c.name() + "@" + c.version())
                        .sorted()
                        .toList();
    }

    /** Claims the job found in {@code bytes} for this member, then deploys it again. */
    void takeOver(StreamJobState found, byte[] bytes) {
        try {
            if (!service.membership().supports(found.requirements())) return;
            state = found;
            written = bytes;
            plan = service.readPlan(id);
            if (plan == null) return;
            long now = service.clock().millis();
            persist(state.withOwner(
                    service.self().uuid(), service.newToken(state), now + StreamService.LEASE.toMillis(), now));
            deploy(null);
            loop();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Lost lost) {
            LOG.log(System.Logger.Level.DEBUG, () -> "Stream job " + id + " is coordinated elsewhere now");
        } catch (RuntimeException e) {
            if (service.running()) {
                LOG.log(System.Logger.Level.WARNING, "Stream job " + id + " stopped on this member", e);
            }
        } finally {
            ended.complete(null);
        }
    }

    private void loop() throws Lost, InterruptedException {
        while (!stopped && service.running()) {
            await(TICK);
            if (stopped || !service.running()) {
                return;
            }
            long now = service.clock().millis();
            String failure = null;
            Report report;
            while ((report = reports.poll()) != null) {
                if (report.generation() != state.generation()) {
                    continue;
                }
                if (report.error() != null) {
                    failure = "subtask " + report.operator() + "." + report.index() + ": " + report.error();
                } else {
                    finished.add(((long) report.operator() << 32) | report.index());
                }
            }
            if (failure != null) {
                int restarts = now - lastFailure > STABLE.toMillis() ? 1 : state.restarts() + 1;
                lastFailure = now;
                if (restarts > MAX_RESTARTS) {
                    fail(failure);
                    return;
                }
                String why = failure;
                LOG.log(System.Logger.Level.WARNING, () -> "Stream job " + id + " restarts: " + why);
                persist(state.withStatus(StreamJobState.Status.RESTARTING, failure, now));
                service.stopEverywhere(id, state.generation());
                service.scheduler().sleep(BACKOFF);
                deploy(null, restarts);
                continue;
            }
            if (redeploy || !state.participantsPresent(service.membership())) {
                LOG.log(
                        System.Logger.Level.INFO,
                        () -> "Stream job " + id + " restarts: a member of its subtasks left");
                deploy(null);
                continue;
            }
            if (finished.size() == state.subtasks()) {
                persist(state.withStatus(StreamJobState.Status.FINISHED, null, now));
                service.end(id);
                LOG.log(System.Logger.Level.INFO, () -> "Stream job " + id + " finished");
                return;
            }
            persist(state.withLease(now + StreamService.LEASE.toMillis(), now));
            checkTrigger();
        }
    }

    /**
     * The checkpoints of a job are triggered from its coordinator's member. A trigger that stopped
     * there while this coordinator still owns the job (its record write seen as another member's)
     * is begun again, for the generation running: otherwise no checkpoint would complete any more.
     */
    private void checkTrigger() {
        if (!state.checkpointing() || service.checkpoints().triggering(id)) {
            return;
        }
        LOG.log(System.Logger.Level.WARNING, () -> "Stream job " + id + ": its checkpoints stopped, begun again");
        try {
            service.beginCheckpoints(id, state);
        } catch (LegioException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Stream job " + id + ": checkpoints not begun again: "
                            + e.getClass().getSimpleName());
        }
    }

    private void deploy(List<StreamRuntime.Split> listed) throws Lost, InterruptedException {
        deploy(listed, state.restarts());
    }

    /**
     * Deploys a new generation of the job's subtasks over the stream workers of the view, from the
     * last complete checkpoint; the splits are listed again unless {@code listed} is given.
     */
    private void deploy(List<StreamRuntime.Split> listed, int restarts) throws Lost, InterruptedException {
        redeploy = false;
        finished.clear();
        List<Member> members = service.membership().workers(state.requirements());
        if (members.isEmpty()) {
            redeploy = true;
            long now = service.clock().millis();
            persist(state.withStatus(
                            StreamJobState.Status.RESTARTING, unavailable(state.name(), state.requirements()), now)
                    .withLease(now + StreamService.LEASE.toMillis(), now));
            return;
        }
        List<StreamRuntime.Split> splits = listed;
        if (splits == null) {
            try {
                // A split listed before keeps the bytes of its first listing: where it starts.
                KeptSplits.Merged merged =
                        service.readSplits(id).merge(service.runtime().splits(plan));
                if (merged.added()) {
                    service.writeSplits(id, written, merged.kept());
                }
                splits = merged.splits();
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                LOG.log(System.Logger.Level.WARNING, "Stream job " + id + " cannot list its splits", e);
                reports.add(new Report(id, state.generation(), 0, 0, "cannot list the splits: " + e));
                return;
            }
        }
        long generation = state.generation() + 1;
        StreamPlacement.Placement placement =
                StreamPlacement.place(members, state.parallelism(), splits, state.placement(), state.assignment());
        long now = service.clock().millis();
        Map<String, Long> attempts = new LinkedHashMap<>();
        placement
                .members()
                .forEach(op -> op.forEach(uuid -> attempts.computeIfAbsent(uuid, service.membership()::generation)));
        persist(state.deployed(generation, restarts, placement.members(), placement.assignment(), attempts, now));
        service.stopEverywhere(id, generation - 1);
        // Before any subtask restores: what was in progress is dropped, the new subtasks are awaited.
        Checkpoints.Start start;
        try {
            start = service.beginCheckpoints(id, state);
        } catch (LegioException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Stream job " + id + ": checkpoints not begun: "
                            + e.getClass().getSimpleName());
            redeploy = true;
            return;
        }

        Map<String, Member> byUuid = new LinkedHashMap<>();
        members.forEach(m -> byUuid.put(m.uuid(), m));
        List<Member> flat = new ArrayList<>();
        placement.members().forEach(op -> op.forEach(uuid -> flat.add(byUuid.get(uuid))));
        Map<String, List<byte[]>> splitsBySubtask = new LinkedHashMap<>();
        for (StreamRuntime.Split split : splits) {
            Integer index = placement.assignment().get(split.id());
            splitsBySubtask.computeIfAbsent("" + index, k -> new ArrayList<>()).add(split.bytes());
        }
        Map<Member, List<Assigned>> perMember = new LinkedHashMap<>();
        for (int op = 0; op < placement.members().size(); op++) {
            List<String> subtasks = placement.members().get(op);
            for (int i = 0; i < subtasks.size(); i++) {
                List<byte[]> own = op == 0 ? splitsBySubtask.getOrDefault("" + i, List.of()) : List.of();
                perMember
                        .computeIfAbsent(byUuid.get(subtasks.get(i)), m -> new ArrayList<>())
                        .add(new Assigned(op, i, own));
            }
        }
        List<CompletableFuture<Message>> answers = new ArrayList<>();
        for (Map.Entry<Member, List<Assigned>> e : perMember.entrySet()) {
            answers.add(service.deployTo(
                    e.getKey(),
                    new Deploy(
                            id,
                            generation,
                            service.self(),
                            attempts.get(e.getKey().uuid()),
                            state.requirements(),
                            state.checkpointing(),
                            start.checkpoint(),
                            start.generation(),
                            state.parallelism(),
                            flat,
                            e.getValue())));
        }
        for (CompletableFuture<Message> answer : answers) {
            try {
                if (service.scheduler().await(answer, service.operationTimeout())
                        instanceof io.fginc.legio.compute.protocol.Failure) redeploy = true;
            } catch (ExecutionException | TimeoutException e) {
                LOG.log(System.Logger.Level.DEBUG, () -> "Stream job " + id + ": a member did not take its subtasks");
                redeploy = true;
            }
        }
        if (!redeploy) {
            persist(state.withStatus(
                    StreamJobState.Status.RUNNING, null, service.clock().millis()));
        }
    }

    private void fail(String error) throws Lost, InterruptedException {
        persist(state.withStatus(
                StreamJobState.Status.FAILED, error, service.clock().millis()));
        service.end(id);
        LOG.log(System.Logger.Level.WARNING, () -> "Stream job " + id + " failed: " + error);
    }

    private void await(Duration timeout) throws InterruptedException {
        CompletableFuture<Void> w = new CompletableFuture<>();
        waiting.set(w);
        if (!reports.isEmpty() || stopped) {
            return;
        }
        try {
            service.scheduler().await(w, timeout);
        } catch (TimeoutException | ExecutionException e) {
            // time for a look
        }
    }

    /** Writes {@code next} over the state last written; {@link Lost} when someone else wrote meanwhile. */
    private void persist(StreamJobState next) throws Lost, InterruptedException {
        byte[] bytes = next.encode();
        if (!service.replaceState(id, written, bytes)) {
            throw new Lost();
        }
        state = next;
        written = bytes;
    }

    /** Another member wrote the job's state: it was cancelled, or taken over. */
    private static final class Lost extends Exception {
        private static final long serialVersionUID = 1L;

        Lost() {
            super(null, null, false, false);
        }
    }
}
