package io.fginc.legio.dataset.api;

import io.fginc.legio.Applications;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.client.protocol.StageCode;
import io.fginc.legio.engine.TaskFailure;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Where datasets start: the entries of a map, a collection, a range of numbers. See {@link Dataset}.
 *
 * <pre>{@code
 * Datasets datasets = Datasets.on(legio);
 * KeyedDataset<String, Integer> scores = datasets.fromMap("scores");   // read where the entries live
 * Dataset<String> words = datasets.fromCollection(List.of("a", "b", "a"), 2);
 * long even = datasets.range(0, 1_000_000, 8).filter(n -> n % 2 == 0).count();
 * }</pre>
 */
public final class Datasets {

    /** The ids an application can give to a write: they can be part of a file name. */
    private static final Pattern WRITE_ID = Pattern.compile("[A-Za-z0-9_-]{1,128}");
    /// Returns the local service on an executing member.
    public static Datasets on(LegioNode member) {
        return member.service(Datasets.class)
                .orElseThrow(() -> new io.fginc.legio.api.LegioException(
                        "Service dataset is disabled on this member. Enable legio-dataset with"
                                + " service(Datasets.SERVICE)"));
    }

    /// Enables the local dataset engine through
    /// [io.fginc.legio.LegioConfig.Builder#service(io.fginc.legio.spi.ServiceDirectory.Capability)].
    public static final Capability SERVICE = new Capability("dataset", 1);

    private static final System.Logger LOG = System.getLogger(Datasets.class.getName());

    private final LegioNode legio;
    private final MemberContext node;
    private final BroadcastStore broadcasts;
    /** The accumulators made here, by id: the jobs' updates are merged into them. */
    private final Map<String, WeakReference<Accumulator<?>>> accumulators;

    private final DatasetCache caches;
    /** The caches unpersisted here: their datasets are computed again by every job. */
    private final Set<String> dropped;

    private final DatasetEngine.Submission remote;
    private final DatasetPublications publications;
    private final DatasetJob.Access access;
    private final Set<Capability> requirements;
    private final boolean pureFunctions;

    /// Creates a planning facade bound to a submission client. Does not activate a local service.
    ///
    /// @param member the caller, which provides serialization, time and membership
    /// @param submission remote execution and monitoring operations
    /// @return the remote view
    public static Datasets connect(LegioNode member, DatasetEngine.Submission submission) {
        return new Datasets(member, MemberContext.of(member), Objects.requireNonNull(submission));
    }

    Datasets(LegioNode legio, MemberContext node) {
        this(legio, node, null);
    }

    private Datasets(LegioNode legio, MemberContext node, DatasetEngine.Submission remote) {
        this.remote = remote;
        this.legio = legio;
        this.node = node;
        this.broadcasts = new BroadcastStore(node);
        this.accumulators = new ConcurrentHashMap<>();
        this.dropped = ConcurrentHashMap.newKeySet();
        this.publications = new DatasetPublications(node);
        this.access = null;
        this.requirements = Set.of();
        this.pureFunctions = false;
        this.caches = new DatasetCache(node.maps(SERVICE), node::partitionCount, legio::nextId);
    }

    private Datasets(Datasets source, DatasetJob.Access access, Set<Capability> requirements, boolean pureFunctions) {
        this.pureFunctions = pureFunctions;
        this.requirements = requirements;
        this.remote = source.remote;
        this.legio = source.legio;
        this.node = source.node;
        this.broadcasts = source.broadcasts;
        this.accumulators = source.accumulators;
        this.caches = source.caches;
        this.dropped = source.dropped;
        this.publications = source.publications;
        this.access = access;
    }

    /// Declares that every job built from this view uses deterministic, side-effect-free functions.
    /// Include source reads, all branches of joins, and action functions in this promise. Never use
    /// this view for external effects. A coordinator may run slow tasks twice on different members.
    /// The original view is unchanged. Normal failure recovery can still retry either kind of job.
    ///
    /// @return a view allowing speculative copies when the coordinator also permits them
    public Datasets forPureFunctions() {
        return new Datasets(this, access, requirements, true);
    }

    /// Restricts all stages to executors with the given runtime, in addition to the connectors
    /// specific to each stage. Use the same view to build both sides of a join.
    ///
    /// @param capability the contract needed to execute the view's code
    /// @return a view keeping the current publication policy and any earlier requirements
    public Datasets requiring(Capability capability) {
        Set<Capability> required = new HashSet<>(requirements);
        required.add(capability);
        return new Datasets(this, access, Set.copyOf(required), pureFunctions);
    }

    /// Checks the caller before a connector inspects data during planning.
    ///
    /// @param required the contracts needed on this member
    /// @throws LegioException if this member cannot perform the operation
    public void requireLocal(Set<Capability> required) {
        if (remote != null) remote.requireLocal(required);
        else node.engine(DatasetEngine.class).requireLocal(required);
    }

    /// A view whose actions also publish their final outcome. Use the same view to build both
    /// sides of a join. Use a tracked action to obtain an id. Publication is opt-in and requires
    /// the submitter until the returned future succeeds. Results must serialize to at most
    /// 256 KiB. For larger results use [KeyedDataset#saveToMapTracked].
    ///
    /// ```java
    /// var access = new DatasetJob.Access(Duration.ofMinutes(5), Set.of(reader.uuid()), Set.of());
    /// var job = Datasets.on(legio).publishing(access).range(0, 100, 4).countTracked();
    /// ```
    ///
    /// @param access retention period and members allowed to read or cancel the action
    /// @return a new view that publishes outcomes of actions created through it
    public Datasets publishing(DatasetJob.Access access) {
        return new Datasets(this, Objects.requireNonNull(access, "access"), requirements, pureFunctions);
    }

    /// Reads a published action from any authorized member. Empty for unknown, unpublished or forgotten
    /// ids. EXPIRED is observable for one minute after the access deadline.
    ///
    /// @param id identifier returned by the tracked action
    /// @return the published outcome, or empty for an unknown, private or forgotten action
    /// @throws SecurityException if this member cannot read this publication
    public Optional<DatasetJob.Outcome> outcome(String id) {
        return publications.read(Objects.requireNonNull(id, "id"), DatasetPublications.View.VALUE);
    }

    /// Inspect a published result without loading application classes or running custom serializers.
    /// The outcome's result is a short textual description (up to 4,096 characters and an ellipsis),
    /// a placeholder for custom data, or null when the action has no result.
    ///
    /// @param id original tracked action identifier
    /// @return the preview under the same access and retention rules as [#outcome]
    /// @throws SecurityException if this member lacks permission to read the publication
    public Optional<DatasetJob.Outcome> outcomePreview(String id) {
        return publications.read(Objects.requireNonNull(id, "id"), DatasetPublications.View.PREVIEW);
    }

    /// Like [#outcome], with the same rights and expiration, without deserializing the application's
    /// result. A monitoring member needs no application classes for this read.
    ///
    /// @param id identifier returned by the tracked action
    /// @return the published state without decoding the result, or empty if unavailable
    /// @throws SecurityException if this member cannot read this publication
    public Optional<DatasetJob.OutcomeStatus> outcomeStatus(String id) {
        return publications
                .read(Objects.requireNonNull(id, "id"), DatasetPublications.View.STATUS)
                .map(DatasetJob.Outcome::status);
    }

    /// Cancels a published action if still running. Returns true if cancellation won, including an earlier
    /// cancellation. Running tasks are interrupted best effort. External effects can remain. Check
    /// [#outcome] for the final state, including after a lost response.
    ///
    /// @param id identifier returned by the tracked action
    /// @return `true` if this or an earlier request won the cancellation race
    /// @throws SecurityException if this member cannot cancel this publication
    public boolean cancelJob(String id) {
        return publications.cancel(Objects.requireNonNull(id, "id"));
    }

    /// The entries of map `mapName`, one partition per partition of the cluster, each read on its primary
    /// from its memory when a job runs. A partition holds the entries its primary has then: writes made
    /// during the job may or may not be seen.
    ///
    /// @param <K> key type of the source map
    /// @param <V> value type of the source map
    /// @param mapName name of the map to read from its primaries at execution time
    /// @return a lazy view of the map entries, partitioned by key
    /// @throws LegioException when the map is encrypted: members do not hold its keys
    public <K, V> KeyedDataset<K, V> fromMap(String mapName) {
        Objects.requireNonNull(mapName, "mapName");
        node.requireReadable(mapName);
        return new KeyedDataset<>(this, new DatasetPlan.MapSource(mapName, node.partitionCount()));
    }

    /// The entries of map `mapName` that have one of `keys`, in the partitions [#fromMap(String)] gives them.
    /// The members read these keys alone, whatever the size of the map. A key that is absent, or given
    /// twice, adds nothing. Like a read of the whole map, it does not extend the idle time of an entry.
    ///
    /// ```java
    /// var two = datasets.<String, Integer>fromMap("scores", List.of("ana", "luc")).collectAsMap();
    /// ```
    ///
    /// @param <K> key type of the source map
    /// @param <V> value type of the source map
    /// @param mapName name of the map to read from its primaries at execution time
    /// @param keys the keys to read, of the class they have in the map: `1` does not find `1L`
    /// @return a lazy view of these entries, partitioned by key
    /// @throws LegioException when the map is encrypted: members do not hold its keys
    public <K, V> KeyedDataset<K, V> fromMap(String mapName, Collection<? extends K> keys) {
        Objects.requireNonNull(mapName, "mapName");
        node.requireReadable(mapName);
        List<byte[]> stored = keys.stream()
                .map(key -> ByteBuffer.wrap(StoredKeys.encode(node.serializer(), key)))
                .distinct()
                .map(ByteBuffer::array)
                .toList();
        return new KeyedDataset<>(this, new DatasetPlan.MapSource(mapName, node.partitionCount(), stored));
    }

    CompletableFuture<Long> countMap(String map) {
        return remote != null
                ? remote.count(map)
                : node.engine(DatasetEngine.class).count(map);
    }

    boolean canCountDirectly() {
        return access == null && requirements.isEmpty();
    }

    /// The elements of `elements`, in order, cut into `slices` partitions of nearly equal size. The
    /// elements are serialized now and travel with each job: keep it for small inputs.
    ///
    /// ```java
    /// var cities = node.engine(DatasetEngine.class).fromCollection(List.of("Paris", "Lyon", "Paris"), 2);
    /// var totals = cities.countBy(city -> city).collectAsMap(); // Paris=2, Lyon=1
    /// ```
    ///
    /// @param <T> element type of the source
    /// @param elements small local input to serialize now and send with each job
    /// @param slices positive number of partitions, which may exceed the number of elements
    /// @return a distributed view preserving the collection's iteration order
    /// @throws IllegalArgumentException if `slices` is less than one
    public <T> Dataset<T> fromCollection(Collection<? extends T> elements, int slices) {
        Objects.requireNonNull(elements, "elements");
        if (slices < 1) {
            throw new IllegalArgumentException("At least one slice: " + slices);
        }
        List<? extends T> all = List.copyOf(elements);
        List<List<byte[]>> parts = new ArrayList<>(slices);
        for (int s = 0; s < slices; s++) {
            List<byte[]> part = new ArrayList<>();
            for (T element : all.subList(all.size() * s / slices, all.size() * (s + 1) / slices)) {
                part.add(node.serializer().toBytes(element));
            }
            parts.add(part);
        }
        return new Dataset<>(this, new DatasetPlan.SliceSource(parts));
    }

    /// The numbers from `start` (inclusive) to `end` (exclusive), cut into `slices` partitions of
    /// consecutive numbers. Only the bounds of each slice travel: the numbers are made on the members. For
    /// example, `range(1, 25, 6)` generates 1 through 24 in six partitions.
    ///
    /// @param start first number, inclusive
    /// @param end upper bound, exclusive
    /// @param slices number of partitions to distribute across the cluster
    /// @return a lazy range, empty when both bounds are equal
    /// @throws IllegalArgumentException if the range is reversed or the slice count is not positive
    public Dataset<Long> range(long start, long end, int slices) {
        if (slices < 1) {
            throw new IllegalArgumentException("At least one slice: " + slices);
        }
        if (end < start) {
            throw new IllegalArgumentException("end " + end + " before start " + start);
        }
        List<List<Long>> bounds = new ArrayList<>(slices);
        long size = end - start;
        for (int s = 0; s < slices; s++) {
            bounds.add(List.of(start + size * s / slices, start + size * (s + 1) / slices));
        }
        Dataset<List<Long>> parts = fromCollection(bounds, slices);
        return new Dataset<>(this, new DatasetPlan.Narrow(parts.plan, new DatasetOps.Expand()));
    }

    /// What the dataset tasks run on this member did since it started; a lite member runs none. Each
    /// member counts only its own tasks: add up every data member's for the cluster.
    ///
    /// @return execution counters measured on this node
    public DatasetStats localStats() {
        if (node.engine(DatasetEngine.class) == null) return new DatasetStats(0, 0, 0, 0);
        DatasetEngine.Stats stats = node.engine(DatasetEngine.class).stats();
        return new DatasetStats(
                stats.partitions(),
                stats.shuffleBytesWritten(),
                stats.shuffleBytesReadLocally(),
                stats.shuffleBytesReadRemotely());
    }

    // --- shared variables ---------------------------------------------------------------------

    /// `value`, written once in the cluster for the functions of dataset jobs to read with
    /// [Broadcast#value()]: each member reads it once, not once per task. Destroy it when no job needs it
    /// any more. See [Broadcast].
    ///
    /// @param <T> type of the shared read-only value
    /// @param value a [java.io.Serializable] value, never changed afterwards
    /// @return a handle usable inside distributed functions
    /// @throws IllegalArgumentException when `value` is not serializable
    public <T> Broadcast<T> broadcast(T value) {
        return broadcasts.put(legio.nextId(), value);
    }

    /// A new accumulator at `zero`, merging updates with `merge`: functions of dataset jobs add to it,
    /// this member reads the total after each action. See [Accumulator].
    ///
    /// @param <T> type of updates and accumulated state
    /// @param zero  the neutral value of `merge`, [java.io.Serializable]
    /// @param merge associative and commutative
    /// @return a handle for reporting mergeable updates from tasks
    public <T> Accumulator<T> accumulator(T zero, Dataset.BinaryOperator<T> merge) {
        Accumulator<T> accumulator = new Accumulator<>(legio.nextId(), zero, merge);
        accumulators.values().removeIf(ref -> ref.get() == null);
        accumulators.put(accumulator.id(), new WeakReference<>(accumulator));
        return accumulator;
    }

    /// A `long` counter: [#accumulator] from 0 by addition.
    ///
    /// @return a long accumulator initialized to zero
    public Accumulator<Long> counter() {
        return accumulator(0L, Long::sum);
    }

    BroadcastStore broadcasts() {
        return broadcasts;
    }

    // --- running jobs -------------------------------------------------------------------------

    <T> DatasetJob.Handle<List<T>> emptyList(StagePipeline.Sink action) {
        return track(action, id -> CompletableFuture.completedFuture(List.of()), null, false);
    }

    <R> DatasetJob.Handle<R> track(DatasetPlan plan, StagePipeline.Sink action, Function<JobResult, R> finish) {
        return track(action, id -> run(id, plan, action, null, finish), null, false);
    }

    private JobPlan declarePurity(JobPlan job, StagePipeline.Sink action) {
        // Even a pure transformation may end in an effectful action. Default new actions to off.
        if (!pureFunctions) return job;
        return switch (action) {
            case StagePipeline.Collect _, StagePipeline.Count _, StagePipeline.Fold _, StagePipeline.TakeOrdered _ ->
                new JobPlan(job.stages(), job.explanations(), true);
            default -> job;
        };
    }

    <R> DatasetJob.Handle<R> recoverable(
            String key, DatasetPlan plan, StagePipeline.Sink action, Function<JobResult, R> finish) {
        if (access != null) throw new IllegalStateException("Recoverable jobs cannot publish through the local caller");
        if (!key.matches("[A-Za-z0-9._-]{1,128}")) throw new IllegalArgumentException("Invalid recovery key");
        String id = "resume." + key;
        // A retry must reproduce the plan even after all local caches have disappeared.
        var job = declarePurity(
                StagePlanner.plan(plan, action, ignored -> DatasetCache.Use.NONE, false, requirements), action);
        CompletableFuture<JobResult> result;
        if (remote == null) result = node.engine(DatasetEngine.class).recoverable(id, job);
        else {
            // Return a handle only once the majority has accepted this exact plan.
            await(remote.accept(id, job));
            result = remote.observe(id, job);
        }
        return new DatasetJob.Handle<>(id, node.link(result, finish));
    }

    /** Consume the distributed result in place, keeping only what the local visitor needs. */
    <R> DatasetJob.Handle<R> visit(
            DatasetPlan plan, Predicate<Record> visitor, Supplier<R> finish, boolean localEffects) {
        var action = new StagePipeline.Collect();
        return track(action, id -> run(id, plan, action, visitor, result -> finish.get()), null, localEffects);
    }

    private <R> DatasetJob.Handle<R> track(
            StagePipeline.Sink action,
            Function<String, CompletableFuture<R>> submit,
            DatasetPublications.Commit commit,
            boolean localEffects) {
        String id = legio.nextId();
        Supplier<CompletableFuture<R>> start = () -> submit.apply(id);
        if (access != null) {
            return new DatasetJob.Handle<>(id, publications.publish(id, access, action, start, commit, localEffects));
        }
        CompletableFuture<R> job = start.get();
        if (commit == null) {
            return new DatasetJob.Handle<>(id, job);
        }
        CompletableFuture<R> done = new CompletableFuture<>();
        job.whenComplete((value, error) -> {
            if (error != null) {
                done.completeExceptionally(error);
                return;
            }
            node.scheduler().execute("dataset-write-commit", () -> {
                try {
                    commit.run();
                    done.complete(value);
                } catch (Exception e) {
                    done.completeExceptionally(e);
                }
            });
        });
        done.whenComplete((value, error) -> {
            if (done.isCancelled()) job.cancel(true);
        });
        return new DatasetJob.Handle<>(id, done);
    }

    private <R> CompletableFuture<R> run(
            String jobId,
            DatasetPlan plan,
            StagePipeline.Sink action,
            Predicate<Record> visitor,
            Function<JobResult, R> finish) {
        CompletableFuture<JobResult> job = new CompletableFuture<>();
        Applications.Classes classes = Applications.current();
        Predicate<Record> visit = visitor == null ? null : r -> classes.get(() -> visitor.test(r));
        submit(jobId, plan, action, visit, Set.of(), false, job);
        return node.link(job, result -> {
            accumulate(result);
            return finish.apply(result);
        });
    }

    /** Merges the accumulator updates of a job's tasks into the accumulators made here. */
    private void accumulate(JobResult result) {
        for (byte[] sideData : result.sideData()) {
            JavaDatasetRuntime.updates(sideData, node).forEach((id, update) -> {
                WeakReference<Accumulator<?>> ref = accumulators.get(id);
                Accumulator<?> accumulator = ref == null ? null : ref.get();
                if (accumulator != null) {
                    accumulator.absorb(update);
                }
            });
        }
    }

    /** The elements of a job's result, partition after partition. */
    List<Object> elements(JobResult result) {
        List<Object> elements = new ArrayList<>();
        for (List<Record> part : result.parts()) {
            for (Record r : part) {
                elements.add(element(r));
            }
        }
        return elements;
    }

    Object element(Record record) {
        Object value = node.serializer().fromBytes(record.value());
        return record.key() == null
                ? value
                : new SimpleImmutableEntry<>(node.serializer().fromBytes(record.key()), value);
    }

    /** Waits for an action's job, without holding a task's compute slot; its failure is thrown as the task threw it. */
    <R> R await(CompletableFuture<R> future) {
        try {
            return node.engine(io.fginc.legio.engine.Compute.class) == null
                    ? node.scheduler().await(future)
                    : node.engine(io.fginc.legio.engine.Compute.class).await(future);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new LegioException("Dataset job failed: " + cause, cause);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted while waiting for a dataset job", e);
        }
    }

    /** The number of partitions of a shuffle with {@code partitioning}. */
    int partitionCount(Partitioning partitioning) {
        return partitioning.isLikeMaps() ? node.partitionCount() : partitioning.partitions();
    }

    /** @throws LegioException when the members cannot write map {@code mapName} */
    void requireWritable(String mapName) {
        Objects.requireNonNull(mapName, "mapName");
        node.requireReadable(mapName);
    }

    private List<DatasetEngine.JobInfo> retainedJobs() {
        return remote == null ? node.engine(DatasetEngine.class).jobs() : await(remote.jobs());
    }

    private DatasetEngine.JobInfo retainedJob(String id) {
        return remote == null ? node.engine(DatasetEngine.class).job(id) : await(remote.job(id));
    }

    // --- monitoring ---

    /// The cluster's jobs, newest first. Ordinary jobs expire about ten minutes after completion.
    /// Recoverable jobs retain their decisions for replay. Each call reads all retained states,
    /// so poll it every few seconds at most.
    ///
    /// @return the job progress records currently retained by the cluster
    /// @throws LegioException when the job states cannot be read
    public List<DatasetJob> jobs() {
        List<DatasetJob> jobs = new ArrayList<>();
        for (DatasetEngine.JobInfo job : retainedJobs()) {
            jobs.add(snapshot(job));
        }
        return jobs;
    }

    /// Reads one job's progress from the cluster without listing all jobs. The snapshot can be absent
    /// before registration, while the plan is unavailable or after an ordinary job expires.
    /// This does not transfer the job's result.
    ///
    /// @param id identifier returned by the tracked action
    /// @return the retained progress record, or empty for an unknown job
    /// @throws LegioException when the job state cannot be read
    public Optional<DatasetJob> job(String id) {
        Objects.requireNonNull(id, "id");
        return Optional.ofNullable(retainedJob(id)).map(Datasets::snapshot);
    }

    /// Reads the progress, plan and stage measurements of one job in a single snapshot. As with
    /// [#job(String)], the result is empty before registration and after expiry.
    ///
    /// @param id identifier returned by the tracked action
    /// @return the job diagnostics, or empty when no record is retained
    /// @throws LegioException when the job state cannot be read
    public Optional<DatasetDiagnostics> jobDiagnostics(String id) {
        Objects.requireNonNull(id, "id");
        return Optional.ofNullable(retainedJob(id)).map(Datasets::diagnostics);
    }

    /// Reads all jobs with stage measurements, newest first. Like [#jobs()], this reads the cluster's job
    /// states on every call. Poll at intervals of several seconds.
    ///
    /// @return the retained stage and task diagnostics for the selected jobs
    /// @throws LegioException when the job states cannot be read
    public List<DatasetDiagnostics> jobDiagnostics() {
        return retainedJobs().stream().map(Datasets::diagnostics).toList();
    }

    private static DatasetDiagnostics diagnostics(DatasetEngine.JobInfo info) {
        Map<Integer, DatasetDiagnostics.Stage> stages = new HashMap<>();
        for (DatasetEngine.StageInfo s : info.stages()) {
            stages.put(
                    s.id(),
                    new DatasetDiagnostics.Stage(
                            s.parents(),
                            s.explanation(),
                            s.durationMicros(),
                            s.shuffleBytes(),
                            s.receivedBytes(),
                            s.retries(),
                            s.slowest().stream()
                                    .map(t -> new DatasetDiagnostics.SlowTask(
                                            t.unit(),
                                            t.partition(),
                                            t.partitionCount(),
                                            t.piece(),
                                            t.pieces(),
                                            t.durationMicros()))
                                    .toList()));
        }
        return new DatasetDiagnostics(snapshot(info), stages);
    }

    private static DatasetJob snapshot(DatasetEngine.JobInfo job) {
        List<DatasetJob.Stage> stages = new ArrayList<>(job.stages().size());
        for (DatasetEngine.StageInfo s : job.stages()) {
            stages.add(new DatasetJob.Stage(s.id(), s.description(), s.partitions(), s.tasks(), s.done(), s.doneBy()));
        }
        return new DatasetJob(
                job.id(),
                job.submitter(),
                job.coordinator(),
                DatasetJob.Status.valueOf(job.status()),
                Instant.ofEpochMilli(job.submitted()),
                Instant.ofEpochMilli(job.updated()),
                stages,
                job.error(),
                job.mandate());
    }

    // --- caching ---

    DatasetCache caches() {
        return caches;
    }

    /** {@code plan}, cached under a new id. */
    DatasetPlan cached(DatasetPlan plan) {
        if (plan instanceof DatasetPlan.Cached) {
            return plan;
        }
        if (Applications.current() instanceof StageCode.Planner) {
            throw new UnsupportedOperationException(
                    "cache() has no effect past this computation, and its copy would stay in memory: remove it");
        }
        if (plan.partitions() > node.partitionCount()) {
            throw new IllegalArgumentException("A cached dataset has at most the cluster's " + node.partitionCount()
                    + " partitions, not " + plan.partitions() + ": repartition it first");
        }
        return new DatasetPlan.Cached(plan, legio.nextId());
    }

    /** Removes the stored partitions of cache {@code id}; the jobs after it compute the dataset again. */
    void unpersist(String id) {
        dropped.add(id);
        caches.drop(id);
    }

    /** How {@code plan}'s stages would use its caches now, for {@code explain()}. */
    String explain(DatasetPlan plan) {
        return explain(plan, new StagePipeline.Collect());
    }

    String explain(DatasetPlan plan, StagePipeline.Sink action) {
        Map<String, DatasetCache.Use> uses = cacheUses(plan, Set.of());
        return StagePlanner.explain(plan, action, id -> uses.getOrDefault(id, DatasetCache.Use.NONE));
    }

    /**
     * Runs {@code plan} into {@code outcome}. When a task finds a cache it reads incomplete, runs it
     * again computing that dataset from its lineage instead, and storing it anew. When the small side of a broadcast
     * join is too large, runs it again without the broadcasts that have a fallback.
     *
     * @param restore the caches to compute and store even if they look complete
     * @param fallback whether broadcast joins that have a fallback use it
     */
    private void submit(
            String jobId,
            DatasetPlan plan,
            StagePipeline.Sink action,
            Predicate<Record> visitor,
            Set<String> restore,
            boolean fallback,
            CompletableFuture<JobResult> outcome) {
        // Cancellation may have won while the cache retry waited in the scheduler.
        if (outcome.isDone()) return;
        Applications.Classes classes = Applications.current();
        CompletableFuture<JobResult> running;
        Map<String, DatasetCache.Use> uses;
        try {
            uses = StagePlanner.exact(action) ? Map.of() : cacheUses(plan, restore);
            JobPlan job = StagePlanner.plan(
                    plan, action, id -> uses.getOrDefault(id, DatasetCache.Use.NONE), fallback, requirements);
            if (!uses.containsValue(DatasetCache.Use.STORE)) job = declarePurity(job, action);
            if (action instanceof StagePipeline.Write write && restore.isEmpty() && !fallback) {
                // Refuse an impossible placement before prepare can overwrite a destination.
                requireLocal(write.sink().localRequirements());
                if (remote == null) node.engine(DatasetEngine.class).validate(job);
                else remote.validate(job);
                write.sink().prepare(write.writeId(), plan.partitions());
            }
            running = remote == null
                    ? node.engine(DatasetEngine.class).run(jobId, job, visitor)
                    : remote.run(jobId, job, visitor, task -> node.scheduler().execute("dataset-visit", task));
        } catch (Exception e) {
            outcome.completeExceptionally(e);
            return;
        }
        outcome.whenComplete((r, e) -> {
            if (e != null) {
                running.cancel(true);
            }
        });
        running.whenComplete((result, error) -> {
            if (error == null) {
                outcome.complete(result);
                return;
            }
            String missing = missingCache(error);
            boolean refused = !fallback && fallsBack(plan, action, error);
            if (!outcome.isDone() && (refused || missing != null && uses.get(missing) == DatasetCache.Use.READ)) {
                Set<String> again = new HashSet<>(restore);
                if (missing != null) {
                    again.add(missing);
                }
                if (refused) {
                    LOG.log(
                            System.Logger.Level.INFO,
                            () -> "Dataset job " + jobId + " runs again: " + error.getMessage());
                }
                node.scheduler()
                        .execute(
                                "dataset-retry-" + jobId,
                                () -> classes.get(() -> {
                                    submit(
                                            DatasetJob.retryId(jobId, legio.nextId()),
                                            plan,
                                            action,
                                            visitor,
                                            again,
                                            fallback || refused,
                                            outcome);
                                    return null;
                                }));
            } else {
                outcome.completeExceptionally(
                        error instanceof BroadcastTooLarge ? new LegioException(error.getMessage()) : error);
            }
        });
    }

    /**
     * Whether {@code plan}, which failed with {@code error}, can run without its broadcasts. Partitions of a
     * {@link DataSink} already written would not be those of the other plan.
     */
    private static boolean fallsBack(DatasetPlan plan, StagePipeline.Sink action, Throwable error) {
        return error instanceof BroadcastTooLarge tooLarge
                && !(tooLarge.resultStarted() && action instanceof StagePipeline.Write)
                && hasFallback(plan);
    }

    private static boolean hasFallback(DatasetPlan plan) {
        return switch (plan) {
            case DatasetPlan.BroadcastJoin join ->
                join.limit().fallback() || hasFallback(join.left()) || hasFallback(join.right());
            case DatasetPlan.Join join -> hasFallback(join.left()) || hasFallback(join.right());
            case DatasetPlan.Union union -> hasFallback(union.left()) || hasFallback(union.right());
            case DatasetPlan.Narrow narrow -> hasFallback(narrow.parent());
            case DatasetPlan.Redistribute move -> hasFallback(move.parent());
            case DatasetPlan.Exchange exchange -> hasFallback(exchange.parent());
            case DatasetPlan.Cached cached -> hasFallback(cached.parent());
            case DatasetPlan.MapSource source -> false;
            case DatasetPlan.SliceSource source -> false;
            case DatasetPlan.SourceRead source -> false;
        };
    }

    /** For each cache in {@code plan}: read it when it is complete, compute and store it otherwise. */
    private Map<String, DatasetCache.Use> cacheUses(DatasetPlan plan, Set<String> restore) {
        Map<String, DatasetCache.Use> uses = new HashMap<>();
        collectCaches(plan, uses, restore);
        return uses;
    }

    private void collectCaches(DatasetPlan plan, Map<String, DatasetCache.Use> uses, Set<String> restore) {
        switch (plan) {
            case DatasetPlan.Cached(DatasetPlan parent, String id) -> {
                if (!uses.containsKey(id)) {
                    uses.put(
                            id,
                            dropped.contains(id)
                                    ? DatasetCache.Use.NONE
                                    : !restore.contains(id) && caches.complete(id, parent.partitions())
                                            ? DatasetCache.Use.READ
                                            : DatasetCache.Use.STORE);
                }
                if (uses.get(id) != DatasetCache.Use.READ) {
                    collectCaches(parent, uses, restore);
                }
            }
            case DatasetPlan.Narrow narrow -> collectCaches(narrow.parent(), uses, restore);
            case DatasetPlan.Redistribute move -> collectCaches(move.parent(), uses, restore);
            case DatasetPlan.Exchange exchange -> collectCaches(exchange.parent(), uses, restore);
            case DatasetPlan.Union union -> {
                collectCaches(union.left(), uses, restore);
                collectCaches(union.right(), uses, restore);
            }
            case DatasetPlan.BroadcastJoin join -> {
                collectCaches(join.left(), uses, restore);
                collectCaches(join.right(), uses, restore);
            }
            case DatasetPlan.Join join -> {
                collectCaches(join.left(), uses, restore);
                collectCaches(join.right(), uses, restore);
            }
            default -> {}
        }
    }

    /** The id of the cache a job found incomplete, when that is why it failed. */
    private String missingCache(Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof TaskFailure failure && failure.exception() != null) {
            try {
                if (node.decodeTask(failure.exception()) instanceof CacheMissingException missing) {
                    return missing.cache();
                }
            } catch (Exception | LinkageError e) {
                return null;
            }
        }
        return null;
    }

    // --- sources and sinks --------------------------------------------------------------------

    /// The elements of `source`, one partition per split. The source lists its splits now, on this member;
    /// each split is read on the member that computes its partition, if possible one the split prefers.
    /// [Dataset#where] right after gives the source the filters it can apply. Modules provide sources for
    /// files and databases (`legio-dataset-csv`, `legio-dataset-parquet`, `legio-dataset-jdbc`).
    ///
    /// @param <T> element type of the source
    /// @param source connector supplying the input splits read by cluster tasks
    /// @return a lazy view of elements read from the connector
    /// @throws LegioException when the source cannot list its splits
    public <T> Dataset<T> read(DataSource<T, ?> source) {
        Objects.requireNonNull(source, "source");
        List<? extends DataSource.Split> splits;
        try {
            requireLocal(source.localRequirements());
            splits = source.splits();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new LegioException("Cannot list the splits of " + source.describe() + ": " + e, e);
        }
        List<byte[]> records = new ArrayList<>(splits.size());
        for (DataSource.Split split : splits) {
            records.add(SplitRecords.frame(
                    split.preferredMembers(), node.serializer().toBytes(split)));
        }
        return new Dataset<>(this, new DatasetPlan.SourceRead(source, records, null));
    }

    /**
     * Runs a job writing {@code plan}'s elements to {@code sink}; its result is the number of elements.
     *
     * @param chosenId the id of the write, or {@code null} for a new one
     */
    DatasetJob.Handle<Long> writeTracked(DatasetPlan plan, DataSink<?> sink, String chosenId) {
        if (chosenId != null) {
            if (!WRITE_ID.matcher(chosenId).matches()) {
                throw new IllegalArgumentException("A write id has 1 to 128 letters, digits, - or _: " + chosenId);
            }
            if (!sink.repeatable()) {
                throw new IllegalArgumentException("The sink " + sink.getClass().getName()
                        + " is not repeatable: a write with a chosen id needs DataSink.repeatable()");
            }
        }
        String writeId = chosenId != null ? chosenId : legio.nextId();
        int partitions = plan.partitions();
        @SuppressWarnings("unchecked")
        DataSink<Object> erased = (DataSink<Object>) sink;
        Applications.Classes classes = Applications.current();
        var action = new StagePipeline.Write(erased, writeId, chosenId != null);
        return track(
                action,
                id -> run(id, plan, action, null, result -> {
                    long total = 0;
                    for (Object written : elements(result)) total += (Long) written;
                    return total;
                }),
                () -> classes.run(() -> {
                    sink.commit(writeId, partitions);
                    return null;
                }),
                false);
    }

    // --- adaptive execution ---

    /// What the jobs this member coordinated corrected while they ran: copies of late tasks, stages
    /// reshaped by the sizes of their shuffles. Add up every data member's for the cluster; subtract two
    /// readings for one job. Settings: [DatasetOptions#ADAPTIVE].
    ///
    /// @return the locally recorded adaptive execution counters
    public AdaptiveStats adaptiveStats() {
        if (node.engine(DatasetEngine.class) == null) return new AdaptiveStats(0, 0, 0, 0, 0);
        DatasetEngine.Adaptive stats = node.engine(DatasetEngine.class).adaptiveStats();
        return new AdaptiveStats(
                stats.speculativeTasks(),
                stats.speculativeWins(),
                stats.adaptedStages(),
                stats.coalescedPartitions(),
                stats.splitPartitions());
    }
}
