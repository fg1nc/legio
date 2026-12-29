package io.fginc.legio.dataset;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.dataset.api.AdaptiveExecution;
import io.fginc.legio.dataset.api.BroadcastTooLarge;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobPlan.BroadcastInput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleInput;
import io.fginc.legio.dataset.api.JobPlan.ShuffleOutput;
import io.fginc.legio.dataset.api.JobPlan.Stage;
import io.fginc.legio.dataset.api.JobResult;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.engine.EngineHost.ClusterView;
import io.fginc.legio.engine.TaskFailure;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

/**
 * Runs one job from this member: stage after stage, it sends the missing partitions to the members
 * {@link TaskPlacement} chooses, records what they computed in the job's state, and starts over
 * until the result stage is complete.
 *
 * <p><b>Lineage.</b> Before each round the coordinator looks for the first stage with missing
 * partitions. A map output on a member that left the view is missing; so is every output of a member
 * from which a task could not fetch its blocks (it restarted, or released the job). The stages that
 * wrote them are thus computed again, from their own inputs, before the stages that read them go on.
 *
 * <p><b>Ownership.</b> Every write of the state is a compare-and-set on the state written before: when
 * another member took the job over (this one looked gone, or its lease ran out), the write fails and
 * this coordinator stops. The submitter then waits for the job's end in its state. Waiting for a round
 * renews the lease every {@link #RENEW}.
 *
 * <p><b>Speculation.</b> A round takes the answers in as they come. A task late by the measure of
 * {@link io.fginc.legio.dataset.api.AdaptiveExecution} is started again on another member under a new attempt; the first
 * answer for a partition counts, as always, and the round cancels what still runs once every
 * partition it sent is done. A loser that answered anyway has its map output released at once
 * ({@link DatasetService#release(Member, ShuffleStore.OutputId)}). A loser cancelled before it
 * answers keeps the output it may have committed until the job ends.
 *
 * <p><b>Adaptive stages.</b> Before the first round of a stage that reads only shuffles, the sizes of
 * their blocks decide its {@link Adaptation}: small partitions read together, skewed ones split by
 * key. The decision is written to the job's state before any of its tasks is sent; the stage's
 * progress is then counted in units, and a member that takes the job over goes on with it.
 *
 * <p><b>Broadcasts.</b> A stage that reads a whole shuffle in each task runs only once all its outputs are measured and
 * within its limit. Otherwise the job fails, before a member copies them.
 *
 * <p><b>Failures.</b> An exception of the application's code fails the job at once. A member that
 * leaves, refuses a task, or no longer serves a partition only leaves partitions missing for the next
 * round; the job fails when no round has made progress for {@code operationTimeout}.
 */
final class JobCoordinator {

    private static final System.Logger LOG = System.getLogger(JobCoordinator.class.getName());

    /** How often a coordinator waiting for its tasks renews its lease. */
    static final Duration RENEW = Duration.ofSeconds(2);

    private final DatasetService service;
    private final String id;
    private final JobPlan plan;
    /** Whether an application on this member waits for the result. */
    private final boolean submitter;

    /** Whose quota the tasks count for: the member that submitted the job. */
    private final String payer;

    private final Predicate<Record> visitor;

    private final CompletableFuture<JobResult> future = new CompletableFuture<>();
    /** Stage id → partition → what counts: the coordinator's working copy of the state's progress. */
    private final Map<Integer, Map<Integer, TaskDone>> done = new TreeMap<>();

    /** Whether tasks of the result stage may have run, even for a coordinator before this one. */
    private boolean resultStarted;

    private volatile List<CompletableFuture<byte[]>> round = List.of();
    /** Whether this coordinator ended the future itself; otherwise the application gave the job up. */
    private volatile boolean settled;

    private JobState state;
    /** The state as last written: the value every compare-and-set expects. */
    private byte[] written;

    private Mandates mandates;
    private Mandates.Entry mandate;

    /** Already accepted or claimed by a majority. The caller observes through the registry. */
    void resume(Mandates registry, Mandates.Entry entry) {
        mandates = registry;
        mandate = entry;
        coordinate();
    }

    /** A job submitted on this member. */
    JobCoordinator(DatasetService service, String id, JobPlan plan, Predicate<Record> visitor) {
        this.service = service;
        this.id = id;
        this.plan = plan;
        this.submitter = true;
        this.payer = service.payer();
        this.visitor = visitor;
        future.whenComplete((r, e) -> cancelRound());
    }

    /** A job found in the cluster, to take over from its previous coordinator. */
    JobCoordinator(DatasetService service, String id, JobPlan plan, JobState state, byte[] written) {
        this.service = service;
        this.id = id;
        this.plan = plan;
        this.submitter = false;
        this.payer = state.submitter();
        this.visitor = null;
        this.state = state;
        this.written = written;
        this.resultStarted = true;
        state.done().forEach((stage, parts) -> done.put(stage, new TreeMap<>(parts)));
        future.whenComplete((r, e) -> cancelRound());
    }

    CompletableFuture<JobResult> future() {
        return future;
    }

    /** Records the new job in the cluster, then coordinates it. */
    void submit() {
        long now = service.clock().millis();
        JobState start =
                JobState.start(service.self().uuid(), service.newToken(), now + DatasetService.LEASE.toMillis(), now);
        byte[] bytes = start.encode();
        try {
            if (!service.createPlan(id, plan) || !service.createState(id, bytes)) {
                future.completeExceptionally(new IllegalArgumentException("A job with id " + id + " exists"));
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.completeExceptionally(new LegioException("Interrupted", e));
            return;
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
            return;
        }
        state = start;
        written = bytes;
        coordinate();
    }

    /** Claims the job for this member, then coordinates it from where its state is. */
    void takeOver() {
        long now = service.clock().millis();
        try {
            persist(state.withOwner(
                    service.self().uuid(), service.newToken(), now + DatasetService.LEASE.toMillis(), now));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.completeExceptionally(new LegioException("Interrupted", e));
            return;
        } catch (Lost | RuntimeException e) {
            future.completeExceptionally(e);
            return;
        }
        coordinate();
    }

    /** This node stops: the job goes on elsewhere once this member is gone. */
    void stop() {
        settled = true;
        future.completeExceptionally(new LegioException("Legio node is stopped"));
    }

    private void coordinate() {
        try {
            loop();
        } catch (Lost lost) {
            LOG.log(System.Logger.Level.DEBUG, () -> "Dataset job " + id + " is coordinated elsewhere now");
            if (future.isDone()) {
                return;
            }
            if (submitter) {
                awaitOther();
            } else {
                future.completeExceptionally(lost);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.completeExceptionally(new LegioException("Interrupted", e));
        } catch (RuntimeException e) {
            if (service.running()) {
                LOG.log(System.Logger.Level.WARNING, "Dataset job " + id + " stopped on this member", e);
            }
            future.completeExceptionally(e);
        }
    }

    private void loop() throws Lost, InterruptedException {
        long deadline = service.clock().millis() + service.operationTimeout().toMillis();
        while (true) {
            if (future.isDone()) {
                if (!settled && mandate == null) {
                    abandon();
                }
                return;
            }
            // An unavailable reference may keep us outside runRound for several leases.
            // Revalidate ownership even while no worker can make progress.
            if (mandate != null) {
                long now = service.clock().millis();
                if (now >= state.leaseUntil() - RENEW.toMillis())
                    persist(state.withLease(now + DatasetService.LEASE.toMillis(), now));
            }
            dropLostOutputs(service.view());
            dropUnmeasuredBroadcasts();
            Stage stage = nextStage();
            if (stage == null) {
                if (finish()) {
                    return;
                }
                continue;
            }
            String tooLarge = tooLarge(stage);
            if (tooLarge != null) {
                fail(tooLarge, BroadcastTooLarge.encoded(resultStarted));
                return;
            }
            if (runRound(stage)) {
                deadline = service.clock().millis() + service.operationTimeout().toMillis();
            } else if (mandate == null && service.clock().millis() > deadline) {
                fail(
                        "No member could compute stage " + stage.id() + " of dataset job " + id + " within "
                                + service.operationTimeout(),
                        null);
                return;
            } else {
                service.scheduler().sleep(Duration.ofMillis(mandate == null ? 50 : 500));
            }
        }
    }

    /** The first stage with missing partitions: the stages it reads are complete. */
    private Stage nextStage() {
        for (Stage stage : plan.stages()) {
            if (!missing(stage).isEmpty()) {
                return stage;
            }
        }
        return null;
    }

    /** The partitions of {@code stage} not computed yet; for an adapted stage, its units. */
    private List<Integer> missing(Stage stage) {
        Map<Integer, TaskDone> parts = done.getOrDefault(stage.id(), Map.of());
        Adaptation adaptation = state.adaptations().get(stage.id());
        int count = adaptation == null ? stage.partitions() : adaptation.unitCount();
        List<Integer> missing = new ArrayList<>();
        for (int p = 0; p < count; p++) {
            if (!parts.containsKey(p)) {
                missing.add(p);
            }
        }
        return missing;
    }

    /** Map outputs kept by members that left the view are lost. */
    private void dropLostOutputs(ClusterView view) {
        for (Stage stage : plan.stages()) {
            Map<Integer, TaskDone> parts = done.get(stage.id());
            if (parts != null && stage.output() instanceof ShuffleOutput) {
                parts.values().removeIf(t -> !view.contains(t.member().uuid()));
            }
        }
    }

    /**
     * The sizes of outputs are not in the job's state: after a takeover, those that a stage still to run reads whole
     * are computed again, so that their limit is checked.
     */
    private void dropUnmeasuredBroadcasts() {
        for (Stage stage : plan.stages()) {
            for (BroadcastInput broadcast : stage.broadcastsRead()) {
                Map<Integer, TaskDone> outputs =
                        done.get(plan.writerOf(broadcast.shuffle()).id());
                if (outputs != null && !missing(stage).isEmpty()) {
                    outputs.values().removeIf(t -> t.sizes().length == 0);
                }
            }
        }
    }

    /** Why {@code stage} cannot run, when it would read too large a shuffle whole; else {@code null}. */
    private String tooLarge(Stage stage) {
        for (BroadcastInput broadcast : stage.broadcastsRead()) {
            long bytes = done.getOrDefault(plan.writerOf(broadcast.shuffle()).id(), Map.of()).values().stream()
                    .mapToLong(t -> Arrays.stream(t.sizes()).sum())
                    .sum();
            if (bytes > broadcast.maxBytes()) {
                return "The small side of a broadcast join takes " + bytes + " bytes, its limit is "
                        + broadcast.maxBytes() + ": raise the limit, or join by shuffling both sides";
            }
        }
        return null;
    }

    /**
     * Sends one round of tasks for the missing partitions of {@code stage}, and takes their answers
     * in as they come, copying the late tasks elsewhere; true when it made progress. The round ends
     * when every partition it sent is done, or every task answered: the tasks still running then
     * lost the race to a copy, and are cancelled.
     */
    private boolean runRound(Stage stage) throws Lost, InterruptedException {
        Adaptation adaptation = adapt(stage);
        List<TaskPlacement.Assignment> assignments = assign(stage, adaptation, missing(stage));
        if (assignments.isEmpty()) {
            return false;
        }
        resultStarted |= stage == plan.resultStage();
        Round r = new Round(stage, adaptation, locations(stage));
        long attempt = service.newId();
        for (TaskPlacement.Assignment a : assignments) {
            r.launch(a.member(), a.partitions(), attempt, false);
        }
        if (future.isDone()) {
            cancelRound();
        }
        long renewAt = service.clock().millis() + RENEW.toMillis();
        while (!r.over()) {
            long now = service.clock().millis();
            if (now >= renewAt) {
                persist(r.measured(state.withLease(now + DatasetService.LEASE.toMillis(), now)));
                renewAt = now + RENEW.toMillis();
            }
            long wait = Math.max(1, renewAt - now);
            if (r.speculating()) {
                wait = Math.min(wait, tick().toMillis());
            }
            try {
                service.scheduler().await(r.anyAnswer(), Duration.ofMillis(wait));
            } catch (TimeoutException | ExecutionException e) {
                // A tick, or an answer: both are looked at below.
            }
            if (r.collect()) {
                return true;
            }
            r.speculate();
        }
        r.cancelRunning();
        long now = service.clock().millis();
        persist(r.measured(state.withDone(done, now).withLease(now + DatasetService.LEASE.toMillis(), now)));
        return r.progressed;
    }

    /** How often a round looks for late tasks: a quarter of the minimum delay, within 10–250 ms. */
    private Duration tick() {
        long quarter = service.adaptiveExecution().speculationMinDelay().toMillis() / 4;
        return Duration.ofMillis(Math.max(10, Math.min(250, quarter)));
    }

    /**
     * How {@code stage} runs: as decided before, or as the sizes of the shuffles it reads now say,
     * once they are all known and before any of its partitions ran. A new decision is written to
     * the job's state before any task uses it, so that a member taking the job over keeps it.
     */
    private Adaptation adapt(Stage stage) throws Lost, InterruptedException {
        Adaptation decided = state.adaptations().get(stage.id());
        if (decided != null) {
            return decided;
        }
        AdaptiveExecution settings = service.adaptiveExecution();
        if (!settings.adaptive()
                || !stage.inputs().stream().allMatch(ShuffleInput.class::isInstance)
                || !done.getOrDefault(stage.id(), Map.of()).isEmpty()) {
            return null;
        }
        List<Adaptation.Output> outputs = new ArrayList<>();
        for (int shuffle : stage.shufflesRead()) {
            done.getOrDefault(plan.writerOf(shuffle).id(), Map.of())
                    .values()
                    .forEach(t -> outputs.add(new Adaptation.Output(t.member().uuid(), t.sizes())));
        }
        List<String> members = service.workers(stage).stream().map(Member::uuid).toList();
        if (members.isEmpty()) return null;
        Adaptation adaptation =
                Adaptation.decide(stage.partitions(), outputs, members, service.parallelism(), true, settings);
        if (adaptation == null) {
            return null;
        }
        long now = service.clock().millis();
        persist(state.withDone(done, now).withAdaptation(stage.id(), adaptation, now));
        service.adapted(adaptation);
        LOG.log(
                System.Logger.Level.DEBUG,
                () -> "Dataset job " + id + ": stage " + stage.id() + " runs " + stage.partitions() + " partitions in "
                        + adaptation.unitCount() + " tasks (" + adaptation.coalesced() + " grouped, "
                        + adaptation.split() + " split)");
        return adaptation;
    }

    /**
     * The tasks for {@code missing} partitions, or units, of {@code stage}. A unit is placed as its
     * first partition would be, which is where its group's bytes are; the pieces of a split partition
     * go to successive members from there. Each unit is one task.
     */
    private List<TaskPlacement.Assignment> assign(Stage stage, Adaptation adaptation, List<Integer> missing) {
        TaskPlacement.View view = service.placementView(plan, stage, snapshot());
        if (adaptation == null || missing.isEmpty()) {
            return service.placement().assign(stage, missing, view);
        }
        List<Adaptation.Unit> units = adaptation.units();
        Set<Integer> proxies = new TreeSet<>();
        missing.forEach(u -> proxies.add(units.get(u).partitions()[0]));
        Map<Integer, Member> placed = new HashMap<>();
        for (TaskPlacement.Assignment a : service.placement().assign(stage, new ArrayList<>(proxies), view)) {
            for (int p : a.partitions()) {
                placed.put(p, a.member());
            }
        }
        List<Member> members = view.dataMembers();
        List<TaskPlacement.Assignment> assignments = new ArrayList<>();
        for (int u : missing) {
            Adaptation.Unit unit = units.get(u);
            Member member = placed.get(unit.partitions()[0]);
            if (member == null) {
                continue;
            }
            if (unit.piece() > 0 && members.contains(member)) {
                member = members.get((members.indexOf(member) + unit.piece()) % members.size());
            }
            assignments.add(new TaskPlacement.Assignment(member, new int[] {u}));
        }
        return assignments;
    }

    /** One task sent in a round. */
    private static final class Sent {
        final Member member;
        final int[] units;
        final long attempt;
        final boolean copy;
        final long started;
        final CompletableFuture<byte[]> answer;
        /** Millis of its answer, -1 while it runs or when it failed. */
        long finished = -1;

        boolean handled;
        boolean copied;

        Sent(Member member, int[] units, long attempt, boolean copy, long started, CompletableFuture<byte[]> answer) {
            this.member = member;
            this.units = units;
            this.attempt = attempt;
            this.copy = copy;
            this.started = started;
            this.answer = answer;
        }
    }

    /** The tasks of one round of a stage, and what they answered. */
    private final class Round {
        private final Stage stage;
        private final List<Adaptation.Unit> units;
        private final List<List<TaskSpec.Location>> locations;
        private final List<Sent> sent = new ArrayList<>();
        /** The partitions, or units, the round computes. */
        private final Set<Integer> wanted = new TreeSet<>();

        private final StageMetrics.Round metrics;
        boolean progressed;

        Round(Stage stage, Adaptation adaptation, List<List<TaskSpec.Location>> locations) {
            this.stage = stage;
            this.units = adaptation == null ? null : adaptation.units();
            this.locations = locations;
            metrics = new StageMetrics.Round(
                    state.metrics().getOrDefault(stage.id(), StageMetrics.UNKNOWN),
                    service.clock().nanos());
        }

        JobState measured(JobState next) {
            return next.withMetrics(stage.id(), metrics.snapshot(service.clock().nanos()));
        }

        void launch(Member member, int[] partitions, long attempt, boolean copy) {
            List<Adaptation.Unit> described = units == null
                    ? List.of()
                    : Arrays.stream(partitions).mapToObj(units::get).toList();
            TaskSpec spec = new TaskSpec(id, service.self().uuid(), stage, partitions, attempt, locations, described);
            sent.add(new Sent(
                    member, partitions, attempt, copy, service.clock().millis(), service.send(member, spec, payer)));
            metrics.launch(partitions);
            Arrays.stream(partitions).forEach(wanted::add);
            round = sent.stream().map(s -> s.answer).toList();
        }

        /** Whether the round is over: everything it sent is done, or every task answered. */
        boolean over() {
            if (future.isDone() || sent.stream().allMatch(s -> s.handled)) {
                return true;
            }
            return done.getOrDefault(stage.id(), Map.of()).keySet().containsAll(wanted);
        }

        /** Whether late tasks of this round may be copied. */
        boolean speculating() {
            return plan.pureFunctions()
                    && service.adaptiveExecution().speculation()
                    && !stage.readsMaps()
                    && service.maxSpeculativeCopies() > 0;
        }

        /** Completes with the next answer of a task still running. */
        CompletableFuture<Object> anyAnswer() {
            return CompletableFuture.anyOf(sent.stream()
                    .filter(s -> !s.handled)
                    .map(s -> s.answer.handle((r, e) -> null))
                    .toArray(CompletableFuture[]::new));
        }

        /** Takes in the answers that came; true when the application's code failed the job. */
        boolean collect() throws Lost, InterruptedException {
            for (Sent s : sent) {
                if (s.handled || !s.answer.isDone()) {
                    continue;
                }
                s.handled = true;
                if (s.answer.isCancelled()) {
                    continue;
                }
                byte[] answer;
                try {
                    answer = s.answer.join();
                } catch (CompletionException e) {
                    Throwable cause = e.getCause() != null ? e.getCause() : e;
                    if (cause instanceof TaskFailure failure) {
                        state = measured(state);
                        fail(failure.getMessage(), failure.exception());
                        return true;
                    }
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Stage " + stage.id() + " of dataset job " + id + " on " + s.member + ": "
                                    + (cause == null
                                            ? "unknown"
                                            : cause.getClass().getSimpleName()));
                    continue;
                }
                s.finished = service.clock().millis();
                boolean won = false;
                for (TaskOutcome outcome : TaskOutcome.decode(answer)) {
                    switch (outcome) {
                        case TaskOutcome.Done d -> {
                            TaskDone first = done.computeIfAbsent(stage.id(), x -> new TreeMap<>())
                                    .putIfAbsent(
                                            d.partition(),
                                            new TaskDone(s.member, s.attempt, d.sizes(), d.result(), d.sideData()));
                            if (first == null) {
                                metrics.accepted(
                                        d,
                                        units == null
                                                ? Adaptation.Unit.whole(d.partition())
                                                : units.get(d.partition()));
                                progressed = true;
                                won = true;
                            } else if (stage.output() instanceof ShuffleOutput out && first.attempt() != s.attempt) {
                                // Beaten by a copy: nothing will read this output.
                                service.release(
                                        s.member,
                                        new ShuffleStore.OutputId(id, out.shuffle(), d.partition(), s.attempt));
                            } else if (d.result() != null && !d.result().equals(first.result())) {
                                service.results().remove(id, d.partition(), d.result());
                            }
                        }
                        case TaskOutcome.NotServed notServed -> {}
                        case TaskOutcome.FetchFailed f -> {
                            Map<Integer, TaskDone> written =
                                    done.get(plan.writerOf(f.shuffle()).id());
                            if (written != null
                                    && written.values()
                                            .removeIf(t -> t.member().uuid().equals(f.member()))) {
                                LOG.log(
                                        System.Logger.Level.DEBUG,
                                        () -> "Dataset job " + id + ": outputs of shuffle " + f.shuffle() + " on "
                                                + f.member() + " are lost, computing them again");
                                progressed = true;
                            }
                        }
                    }
                }
                if (won && s.copy) {
                    service.speculationWon();
                }
            }
            return false;
        }

        /** Copies unfinished partitions to another member while the round has spare copy slots. */
        void speculate() {
            if (future.isDone() || !speculating()) {
                return;
            }
            Map<Integer, TaskDone> parts = done.getOrDefault(stage.id(), Map.of());
            int unitsDone = (int) wanted.stream().filter(parts::containsKey).count();
            // Tasks that failed are out of the picture: their partitions wait for the next round.
            List<Sent> considered =
                    sent.stream().filter(s -> !s.handled || s.finished >= 0).toList();
            List<Speculation.Task> tasks = considered.stream()
                    .map(s -> new Speculation.Task(s.started, s.finished, s.copy, s.copied))
                    .toList();
            int available = Speculation.availableCopies(tasks, service.maxSpeculativeCopies());
            if (available == 0) return;
            long now = service.clock().millis();
            for (int i : Speculation.late(tasks, unitsDone, wanted.size(), now, service.adaptiveExecution())) {
                Sent late = considered.get(i);
                int[] left = Arrays.stream(late.units)
                        .filter(u -> !parts.containsKey(u))
                        .toArray();
                Member other = elsewhere(late.member);
                if (left.length == 0 || other == null) {
                    continue;
                }
                late.copied = true;
                launch(other, left, service.newId(), true);
                service.speculated();
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Dataset job " + id + ": stage " + stage.id() + " task on " + late.member
                                + " is late after " + (now - late.started) + " ms, copied to " + other);
                if (--available == 0) break;
            }
        }

        /** The data member other than {@code late} with the fewest tasks of this round running, first in the view. */
        private Member elsewhere(Member late) {
            Member best = null;
            long fewest = Long.MAX_VALUE;
            for (Member m : service.workers(stage)) {
                if (m.uuid().equals(late.uuid())) {
                    continue;
                }
                long running = sent.stream()
                        .filter(s -> !s.handled && s.member.uuid().equals(m.uuid()))
                        .count();
                if (running < fewest) {
                    best = m;
                    fewest = running;
                }
            }
            return best;
        }

        /** Cancels the tasks still running: a copy answered for them, or the job ended. */
        void cancelRunning() {
            sent.stream().filter(s -> !s.handled).forEach(s -> s.answer.cancel(true));
        }
    }

    /** For each input of {@code stage}, the map outputs of the shuffle it reads. */
    private List<List<TaskSpec.Location>> locations(Stage stage) {
        List<List<TaskSpec.Location>> locations = new ArrayList<>();
        for (JobPlan.Input input : stage.inputs()) {
            List<TaskSpec.Location> outputs = new ArrayList<>();
            int shuffle = switch (input) {
                case ShuffleInput(int read) -> read;
                case BroadcastInput(int read, long maxBytes) -> read;
                case JobPlan.MapInput map -> -1;
                case JobPlan.SliceInput slices -> -1;
            };
            if (shuffle >= 0) {
                done.getOrDefault(plan.writerOf(shuffle).id(), Map.of())
                        .forEach((p, t) -> outputs.add(new TaskSpec.Location(p, t.member(), t.attempt())));
            }
            locations.add(outputs);
        }
        return locations;
    }

    /**
     * Ends the job, every stage complete; false when a part of the result was lost (its chunks
     * cannot be read any more): that partition is then missing, and computed again.
     */
    private boolean finish() throws Lost, InterruptedException {
        JobResult result = null;
        if (mandate != null) {
            // Never validate a checkpoint whose referenced chunks are currently unavailable.
            for (var part : done.getOrDefault(plan.resultStage().id(), Map.of()).entrySet()) {
                if (!service.results()
                        .available(id, part.getKey(), part.getValue().result())) {
                    service.scheduler().sleep(Duration.ofMillis(500));
                    return false;
                }
            }
        }
        if (submitter && visitor == null) {
            Map<Integer, TaskDone> parts = done.get(plan.resultStage().id());
            List<Integer> lost = new ArrayList<>();
            result = result(id, plan, done, service.results(), lost);
            if (result == null) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Dataset job " + id + ": result partitions " + lost + " lost, computing them again");
                lost.forEach(parts::remove);
                return false;
            }
        }
        long now = service.clock().millis();
        persist(state.withDone(done, now).succeeded(now));
        service.release(id);
        settled = true;
        if (visitor != null) {
            visit(state, written);
        } else if (submitter) {
            future.complete(result);
            retire();
        } else {
            future.complete(null);
        }
        return true;
    }

    /** Records the failure, for a submitter that waits elsewhere, and fails the local future. */
    private void fail(String error, byte[] exception) throws Lost, InterruptedException {
        persist(state.failed(error, exception, service.clock().millis()));
        service.release(id);
        settled = true;
        future.completeExceptionally(BroadcastTooLarge.failure(error, exception));
        if (submitter) {
            retire();
        }
    }

    /** The application gave up on the job: removes it, which stops any other coordinator too. */
    private void abandon() {
        forget();
        service.release(id);
    }

    /**
     * The submitter has the outcome: the result chunks go, the state stays visible without its
     * result until it is removed.
     */
    private void retire() {
        removeResults(id, plan, state, service.results());
        service.retireState(id, written, state);
    }

    /** Removes the result chunks of the partitions that {@code state} counts. */
    private static void removeResults(String id, JobPlan plan, JobState state, ResultStore results) {
        state.done(plan.resultStage().id()).forEach((p, t) -> {
            if (t.result() != null) {
                results.remove(id, p, t.result());
            }
        });
    }

    private void forget() {
        try {
            service.deleteState(id);
        } catch (RuntimeException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Dataset job " + id + " not removed: " + e.getClass().getSimpleName());
        }
    }

    /** The job moved to another coordinator: waits for its end in the job's state. */
    private void awaitOther() {
        try {
            while (!future.isDone() && service.running()) {
                service.scheduler().sleep(Duration.ofMillis(500));
                byte[] bytes;
                try {
                    bytes = service.readState(id);
                } catch (RuntimeException e) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Dataset job " + id + " not read: "
                                    + e.getClass().getSimpleName());
                    continue;
                }
                if (bytes == null) {
                    settled = true;
                    future.completeExceptionally(new LegioException("Dataset job " + id + " was removed"));
                    return;
                }
                JobState current = JobState.decode(bytes);
                switch (current.status()) {
                    case RUNNING -> {}
                    case SUCCEEDED -> {
                        settled = true;
                        if (visitor != null) {
                            visit(current, bytes);
                            return;
                        }
                        List<Integer> lost = new ArrayList<>();
                        JobResult result = result(id, plan, current.done(), service.results(), lost);
                        if (result == null) {
                            future.completeExceptionally(new LegioException(
                                    "Dataset job " + id + ": the result of partitions " + lost + " was lost"));
                        } else {
                            future.complete(result);
                        }
                        removeResults(id, plan, current, service.results());
                        service.retireState(id, bytes, current);
                    }
                    case FAILED -> {
                        settled = true;
                        future.completeExceptionally(BroadcastTooLarge.failure(current.error(), current.errorBytes()));
                        service.retireState(id, bytes, current);
                    }
                }
            }
            if (!settled && service.running()) {
                forget();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.completeExceptionally(new LegioException("Interrupted", e));
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
    }

    /**
     * The job's result: the parts of the result stage, read a chunk at a time from {@code results},
     * and the side data of every stage; {@code null} when parts are lost, their partitions then in
     * {@code lost}.
     */
    static JobResult result(
            String id,
            JobPlan plan,
            Map<Integer, Map<Integer, TaskDone>> done,
            ResultStore results,
            List<Integer> lost) {
        List<List<Record>> parts = new ArrayList<>();
        done.getOrDefault(plan.resultStage().id(), Map.of()).forEach((p, t) -> {
            List<Record> part = t.result() == null ? null : results.read(id, p, t.result());
            if (part == null) {
                lost.add(p);
            } else {
                parts.add(part);
            }
        });
        if (!lost.isEmpty()) {
            return null;
        }
        return new JobResult(parts, sideData(plan, done));
    }

    /**
     * Visit only once ownership is settled: a lost lease or cache retry must never replay a prefix.
     * A chunk lost during traversal fails the action. Release even unread chunks before returning.
     */
    private void visit(JobState completed, byte[] expected) {
        try {
            readAndRetire(completed, expected);
            future.complete(new JobResult(List.of(), sideData(plan, completed.done())));
        } catch (RuntimeException | Error failure) {
            future.completeExceptionally(failure);
        }
    }

    private void readAndRetire(JobState completed, byte[] expected) {
        try {
            for (var entry : completed.done(plan.resultStage().id()).entrySet()) {
                int partition = entry.getKey();
                ResultStore.Part part = entry.getValue().result();
                if (part == null) {
                    throw new LegioException("Missing result for job " + id + ", partition " + partition);
                }
                for (int c = 0; c < part.chunks(); c++) {
                    if (future.isDone()) return;
                    List<Record> chunk = service.results().readChunk(id, partition, part, c);
                    if (chunk == null) {
                        throw new LegioException(
                                "Lost result chunk " + c + " for job " + id + ", partition " + partition);
                    }
                    for (Record record : chunk) {
                        if (future.isDone() || !visitor.test(record)) return;
                    }
                }
            }
        } finally {
            removeResults(id, plan, completed, service.results());
            service.retireState(id, expected, completed);
        }
    }

    private static List<byte[]> sideData(JobPlan plan, Map<Integer, Map<Integer, TaskDone>> done) {
        List<byte[]> sideData = new ArrayList<>();
        for (Stage stage : plan.stages()) {
            done.getOrDefault(stage.id(), Map.of()).values().forEach(t -> {
                if (t.sideData() != null) {
                    sideData.add(t.sideData());
                }
            });
        }
        return sideData;
    }

    /**
     * Writes {@code next} over the state written before, or learns that the job is no longer ours.
     * A state that cannot be written in time counts as lost too: once the lease runs out, another
     * member takes the job over from what was written last.
     */
    private void persist(JobState next) throws Lost, InterruptedException {
        byte[] bytes = next.encode();
        boolean written;
        try {
            if (mandate == null) {
                written = service.replaceState(id, this.written, bytes);
            } else {
                var confirmed = mandates.publish(mandate, bytes, next.status() != JobState.Status.RUNNING);
                written = confirmed != null;
                if (written) mandate = confirmed;
            }
        } catch (RuntimeException e) {
            LOG.log(
                    System.Logger.Level.DEBUG,
                    () -> "Dataset job " + id + ": state not written: "
                            + e.getClass().getSimpleName());
            written = false;
        }
        if (!written) {
            cancelRound();
            throw new Lost();
        }
        state = next;
        this.written = bytes;
    }

    private Map<Integer, Map<Integer, TaskDone>> snapshot() {
        Map<Integer, Map<Integer, TaskDone>> copy = new TreeMap<>();
        done.forEach((stage, parts) -> copy.put(stage, Map.copyOf(parts)));
        return copy;
    }

    private void cancelRound() {
        round.forEach(task -> task.cancel(true));
    }

    /** The job's state was changed by another member: it is not this coordinator's any more. */
    private static final class Lost extends Exception {
        private static final long serialVersionUID = 1L;

        Lost() {
            super("The job is coordinated by another member", null, false, false);
        }
    }
}
