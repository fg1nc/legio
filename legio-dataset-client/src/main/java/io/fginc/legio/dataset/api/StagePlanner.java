package io.fginc.legio.dataset.api;

import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/**
 * Cuts a dataset's lineage into stages: a stage runs, partition by partition, every narrow
 * transformation from its inputs (map entries, slices, or shuffles of earlier stages) up to the
 * next shuffle, or up to the job's action. Each {@link DatasetPlan.Exchange} or
 * {@link DatasetPlan.Join} ends the stages that feed it and starts a new one. A {@link DatasetPlan.BroadcastJoin} ends
 * only those of its small side: the large side goes on in the same stage.
 *
 * <p><b>Co-partitioning.</b> A dataset whose entries already sit where a shuffle would send them
 * ({@link DatasetPlan#partitionedBy()} is the shuffle's partitioning, with as many partitions) is
 * not shuffled again: each side of a join that is spread that way is read in place, in the join's
 * own stage, and {@code partitionBy} to its own partitioning changes nothing. Two maps join without
 * any shuffle, each partition on its primary; so do a map and the result of a {@code reduceByKey}
 * spread {@link Partitioning#likeMaps() like the maps}, with one shuffle instead of two.
 */
final class StagePlanner {

    private final List<JobPlan.Stage> stages = new ArrayList<>();
    private final List<String> descriptions = new ArrayList<>();
    /** How the job uses each cached dataset, by cache id. */
    private final Function<String, DatasetCache.Use> caches;

    /** Shared plans omit application-supplied source descriptions and filter literals. */
    private final boolean shared;

    /** Whether joins that may fall back from a broadcast do. */
    private final boolean fallback;

    /**
     * Whether two jobs of this plan must spread the elements the same way: no stage that reads only shuffles is
     * reshaped by their sizes, which would change the ranks a round-robin shuffle goes by.
     */
    private final boolean exact;

    /** Runtime code shared by all stages of this job, independent of their inputs. */
    private final Set<Capability> requirements;

    private int shuffles;

    private StagePlanner(
            Function<String, DatasetCache.Use> caches,
            boolean shared,
            boolean fallback,
            boolean exact,
            Set<Capability> requirements) {
        this.exact = exact;
        this.requirements = requirements;
        this.shared = shared;
        this.caches = caches;
        this.fallback = fallback;
    }

    /** The stages that compute {@code root} and give its elements to {@code action}, caches unused. */
    static JobPlan plan(DatasetPlan root, StagePipeline.Sink action) {
        return plan(root, action, id -> DatasetCache.Use.NONE, false, Set.of());
    }

    /** One line per stage, in the order they run, caches unused. */
    static String explain(DatasetPlan root) {
        return explain(root, id -> DatasetCache.Use.NONE);
    }

    /**
     * The stages that compute {@code root} and give its elements to {@code action}; {@code caches}
     * says, by cache id, whether a cached dataset is read, or computed and stored.
     *
     * @param fallback whether the broadcast joins that have a {@linkplain BroadcastLimit#fallback() fallback} use it
     */
    static JobPlan plan(
            DatasetPlan root,
            StagePipeline.Sink action,
            Function<String, DatasetCache.Use> caches,
            boolean fallback,
            Set<Capability> requirements) {
        StagePlanner planner = new StagePlanner(caches, true, fallback, exact(root, action), requirements);
        planner.finish(root, action);
        return new JobPlan(planner.stages, planner.descriptions);
    }

    /**
     * Whether {@code action} may be finished by another job of {@code root}, in which the partition of an element
     * depends on its rank: this job must then neither adapt its stages nor read caches, stored by a job that could.
     */
    static boolean exact(DatasetPlan root, StagePipeline.Sink action) {
        return action instanceof StagePipeline.Write write && write.chosen() && spreadsByRank(root);
    }

    private static boolean spreadsByRank(DatasetPlan plan) {
        return switch (plan) {
            case DatasetPlan.Redistribute move -> true;
            case DatasetPlan.Union union -> true;
            case DatasetPlan.BroadcastJoin join -> spreadsByRank(join.left()) || spreadsByRank(join.right());
            case DatasetPlan.Join join -> spreadsByRank(join.left()) || spreadsByRank(join.right());
            case DatasetPlan.Narrow narrow -> spreadsByRank(narrow.parent());
            case DatasetPlan.Exchange exchange -> spreadsByRank(exchange.parent());
            case DatasetPlan.Cached cached -> spreadsByRank(cached.parent());
            case DatasetPlan.MapSource source -> false;
            case DatasetPlan.SliceSource source -> false;
            case DatasetPlan.SourceRead source -> false;
        };
    }

    /** One line per stage, in the order they run, the caches used as {@code caches} says. */
    static String explain(DatasetPlan root, Function<String, DatasetCache.Use> caches) {
        return explain(root, new StagePipeline.Collect(), caches);
    }

    static String explain(DatasetPlan root, StagePipeline.Sink action, Function<String, DatasetCache.Use> caches) {
        StagePlanner planner = new StagePlanner(caches, false, false, exact(root, action), Set.of());
        planner.finish(root, action);
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < planner.stages.size(); i++) {
            JobPlan.Stage stage = planner.stages.get(i);
            text.append("Stage ")
                    .append(stage.id())
                    .append(" (")
                    .append(stage.partitions())
                    .append(stage.partitions() == 1 ? " task): " : " tasks): ")
                    .append(planner.descriptions.get(i))
                    .append('\n');
        }
        return text.toString();
    }

    /** A single partition can return its ranking directly. Otherwise one task merges all local rankings. */
    private void finish(DatasetPlan root, StagePipeline.Sink action) {
        if (action instanceof StagePipeline.TakeOrdered order && root.partitions() > 1) {
            int shuffle = shuffles++;
            var output = new JobPlan.ShuffleOutput(shuffle, JobPlan.Partitioning.roundRobin(1));
            stage(root, output, new StagePipeline.ToCandidates(order));
            var candidates = new Read(
                    List.of(new JobPlan.ShuffleInput(shuffle)),
                    new StagePipeline.Candidates(),
                    null,
                    "merge candidates from shuffle " + shuffle);
            stage(candidates, 1, new JobPlan.ResultOutput(), order);
        } else {
            stage(root, new JobPlan.ResultOutput(), action);
        }
    }

    /** Adds the stage that computes {@code plan} into {@code output}, after the stages it reads; returns its id. */
    private int stage(DatasetPlan plan, JobPlan.Output output, StagePipeline.Sink sink) {
        return stage(numbered(read(plan), sink, plan.partitions()), plan.partitions(), output, sink);
    }

    /** Follow only sources fused into this stage. Shuffle and cache readers need no upstream connector. */
    private static void collect(StagePipeline.Source source, Set<Capability> required) {
        switch (source) {
            case StagePipeline.Splits splits -> required.addAll(splits.source().requirements());
            case StagePipeline.JoinedInPlace join -> {
                collect(join.left().source(), required);
                collect(join.right().source(), required);
            }
            case StagePipeline.JoinedWithBroadcast join -> collect(join.large().source(), required);
            case StagePipeline.Numbered numbered -> collect(numbered.inner(), required);
            case StagePipeline.Storing storing -> collect(storing.lineage().source(), required);
            default -> {}
        }
    }

    private int stage(Read read, int partitions, JobPlan.Output output, StagePipeline.Sink sink) {
        int id = stages.size();
        StagePipeline pipeline = new StagePipeline(read.source(), read.op(), sink);
        Set<Capability> required = new HashSet<>(requirements);
        collect(read.source(), required);
        if (sink instanceof StagePipeline.Write write)
            required.addAll(write.sink().requirements());
        stages.add(new JobPlan.Stage(
                id, partitions, read.inputs(), output, JavaDatasetRuntime.encode(pipeline), required));
        String ops = read.op() == null ? "" : " → " + operation(read.op());
        if (sink instanceof StagePipeline.ToCandidates local) {
            ops += " → local takeOrdered(" + local.order().limit() + ")";
        } else if (sink instanceof StagePipeline.TakeOrdered order) {
            ops += " → takeOrdered(" + order.limit() + ")";
        }
        String to = switch (output) {
            case JobPlan.ShuffleOutput(int shuffle, JobPlan.Partitioning p) ->
                " → shuffle " + shuffle + " (" + p.description() + ", " + p.partitions() + " partitions)";
            case JobPlan.ResultOutput result -> " → result";
        };
        descriptions.add(read.from() + ops + to);
        return id;
    }

    private int roundRobin(DatasetPlan parent, int partitions) {
        int shuffle = shuffles++;
        var output = new JobPlan.ShuffleOutput(shuffle, JobPlan.Partitioning.roundRobin(partitions));
        stage(parent, output, new StagePipeline.ToRoundRobin());
        return shuffle;
    }

    /** How a stage reads {@code plan}: its inputs, and the narrow ops on the way. */
    private Read read(DatasetPlan plan) {
        return switch (plan) {
            case DatasetPlan.MapSource(String map, int partitions) ->
                new Read(List.of(new JobPlan.MapInput(map)), new StagePipeline.Entries(), null, "map '" + map + "'");
            case DatasetPlan.SliceSource(List<List<byte[]>> slices) ->
                new Read(
                        List.of(new JobPlan.SliceInput(slices)),
                        new StagePipeline.Values(),
                        null,
                        slices.size() + " slices");
            case DatasetPlan.Narrow(DatasetPlan parent, DatasetPlan.Op op) -> {
                Read before = read(parent);
                yield new Read(
                        before.inputs(),
                        before.source(),
                        before.op() == null ? op : before.op().then(op),
                        before.from());
            }
            case DatasetPlan.Redistribute(DatasetPlan parent, int partitions) -> {
                int shuffle = roundRobin(parent, partitions);
                yield new Read(
                        List.of(new JobPlan.ShuffleInput(shuffle)),
                        new StagePipeline.Values(),
                        null,
                        "shuffle " + shuffle);
            }
            case DatasetPlan.Union union -> {
                int first = roundRobin(union.left(), union.partitions());
                int second = roundRobin(union.right(), union.partitions());
                yield new Read(
                        List.of(new JobPlan.ShuffleInput(first), new JobPlan.ShuffleInput(second)),
                        new StagePipeline.Concatenated(),
                        null,
                        "union of shuffles " + first + " and " + second);
            }
            case DatasetPlan.Exchange(
                    DatasetPlan parent,
                    Partitioning p,
                    int partitions,
                    DatasetPlan.Combine combine) -> {
                if (combine instanceof DatasetPlan.Keep && spreadAlready(parent, p, partitions)) {
                    // Every entry is already in the partition the shuffle would send it to.
                    yield read(parent);
                }
                int shuffle = shuffles++;
                stage(parent, shuffleOutput(shuffle, p, partitions), new StagePipeline.ToShuffle(combine));
                String what = switch (combine) {
                    case DatasetPlan.Keep keep -> "shuffle ";
                    case DatasetPlan.Reduce reduce -> "reduce by key of shuffle ";
                    case DatasetPlan.Group group -> "group by key of shuffle ";
                };
                yield new Read(
                        List.of(new JobPlan.ShuffleInput(shuffle)),
                        new StagePipeline.Shuffled(combine),
                        null,
                        what + shuffle);
            }
            case DatasetPlan.Join(
                    DatasetPlan left,
                    DatasetPlan right,
                    Partitioning p,
                    int partitions,
                    DatasetPlan.JoinKind kind)
            when spreadAlready(left, p, partitions) || spreadAlready(right, p, partitions) -> {
                // Co-partitioned: a side already spread this way is read in place, where it is.
                Read first = spreadAlready(left, p, partitions) ? read(left) : shuffled(left, p, partitions);
                Read second = spreadAlready(right, p, partitions) ? read(right) : shuffled(right, p, partitions);
                List<JobPlan.Input> inputs = new ArrayList<>(first.inputs());
                inputs.addAll(second.inputs());
                yield new Read(
                        inputs,
                        new StagePipeline.JoinedInPlace(first.side(), second.side(), kind),
                        null,
                        kind.description + " in place of " + described(first) + " and " + described(second));
            }
            case DatasetPlan.SourceRead read -> sourceRead(read);
            case DatasetPlan.Join(
                    DatasetPlan left,
                    DatasetPlan right,
                    Partitioning p,
                    int partitions,
                    DatasetPlan.JoinKind kind) -> {
                int first = shuffles++;
                stage(left, shuffleOutput(first, p, partitions), new StagePipeline.ToShuffle(new DatasetPlan.Keep()));
                int second = shuffles++;
                stage(right, shuffleOutput(second, p, partitions), new StagePipeline.ToShuffle(new DatasetPlan.Keep()));
                yield new Read(
                        List.of(new JobPlan.ShuffleInput(first), new JobPlan.ShuffleInput(second)),
                        new StagePipeline.Joined(kind),
                        null,
                        kind.description + " of shuffles " + first + " and " + second);
            }
            case DatasetPlan.BroadcastJoin join when fallback && join.limit().fallback() -> read(join.shuffled());
            case DatasetPlan.BroadcastJoin(
                    DatasetPlan left,
                    DatasetPlan right,
                    DatasetPlan.JoinKind kind,
                    BroadcastLimit limit) -> {
                Read large = read(left);
                int shuffle = shuffles++;
                stage(
                        right,
                        new JobPlan.ShuffleOutput(shuffle, new JobPlan.Partitioning(false, 1)),
                        new StagePipeline.ToShuffle(new DatasetPlan.Keep()));
                List<JobPlan.Input> inputs = new ArrayList<>(large.inputs());
                inputs.add(new JobPlan.BroadcastInput(shuffle, limit.maxBytes()));
                yield new Read(
                        inputs,
                        new StagePipeline.JoinedWithBroadcast(large.side(), kind),
                        null,
                        "broadcast " + kind.description + " of " + described(large) + " with all of shuffle " + shuffle
                                + " (" + limit.maxBytes() + " bytes at most"
                                + (limit.fallback() ? ", else " + kind.description : "")
                                + ")");
            }
            case DatasetPlan.Cached(DatasetPlan parent, String id) -> cached(parent, id);
        };
    }

    /**
     * How a stage reads a cached dataset: its stored partitions from the cache's map, each on the
     * primary that holds it; or its lineage, storing each partition on the way.
     */
    private Read cached(DatasetPlan parent, String id) {
        return switch (caches.apply(id)) {
            case READ ->
                new Read(
                        List.of(new JobPlan.MapInput(DatasetCache.mapName(id))),
                        new StagePipeline.Stored(id),
                        null,
                        "cache " + id);
            case STORE -> {
                Read lineage = read(parent);
                List<JobPlan.Input> inputs = new ArrayList<>(lineage.inputs());
                inputs.add(new JobPlan.SliceInput(StagePipeline.Numbered.slices(parent.partitions())));
                yield new Read(
                        inputs,
                        new StagePipeline.Numbered(
                                new StagePipeline.Storing(lineage.side(), new DatasetCache.Writer(id))),
                        null,
                        described(lineage) + " → into cache " + id);
            }
            case NONE -> read(parent);
        };
    }

    /** One side of a join that must move: shuffled by {@code p}, then read as it is. */
    private Read shuffled(DatasetPlan side, Partitioning p, int partitions) {
        int shuffle = shuffles++;
        stage(side, shuffleOutput(shuffle, p, partitions), new StagePipeline.ToShuffle(new DatasetPlan.Keep()));
        return new Read(
                List.of(new JobPlan.ShuffleInput(shuffle)),
                new StagePipeline.Shuffled(new DatasetPlan.Keep()),
                null,
                "shuffle " + shuffle);
    }

    /** Whether the entries of {@code plan} already sit in the partition {@code p} gives their key. */
    private static boolean spreadAlready(DatasetPlan plan, Partitioning p, int partitions) {
        return p.equals(plan.partitionedBy()) && plan.partitions() == partitions;
    }

    private static JobPlan.ShuffleOutput shuffleOutput(int shuffle, Partitioning p, int partitions) {
        return new JobPlan.ShuffleOutput(shuffle, new JobPlan.Partitioning(p.isLikeMaps(), partitions));
    }

    /** The inputs of a stage, how its pipeline reads them, the ops it runs, and a few words on where it reads. */
    private record Read(List<JobPlan.Input> inputs, StagePipeline.Source source, DatasetPlan.Op op, String from) {

        /** This read as one side of a join in place. */
        StagePipeline.Side side() {
            return new StagePipeline.Side(source, op, inputs.size());
        }
    }

    private String described(Read read) {
        return read.op() == null ? read.from() : read.from() + " → " + operation(read.op());
    }

    private String operation(DatasetPlan.Op op) {
        if (!shared) return op.name();
        if (op instanceof DatasetOps.Where) return "where …";
        if (op instanceof DatasetPlan.Chain chain) {
            return String.join(" → ", chain.ops().stream().map(this::operation).toList());
        }
        return op.name();
    }

    // --- external sources and sinks ---

    /** A source's splits as one slice each, read by the source on the members. */
    private Read sourceRead(DatasetPlan.SourceRead read) {
        List<List<byte[]>> slices = new ArrayList<>();
        read.splits().forEach(split -> slices.add(List.of(split)));
        if (slices.isEmpty()) {
            slices.add(List.of());
        }
        return new Read(
                List.of(new JobPlan.SliceInput(slices)),
                new StagePipeline.Splits(read.source(), read.filter()),
                null,
                shared
                        ? "external source" + (read.filter() == null ? "" : " where …")
                        : read.source().describe() + (read.filter() == null ? "" : " where " + read.filter()));
    }

    /**
     * {@code read}, plus the number of each partition as a last input when {@code sink} needs it
     * ({@link StagePipeline.Sink#numbered()}): a slice of one record per partition. A stage that
     * stores a cache has it already. The engine never reshapes a stage with such an input: an
     * {@link #exact} job gives one to each stage it could reshape.
     */
    private Read numbered(Read read, StagePipeline.Sink sink, int partitions) {
        boolean fixed = exact && read.inputs().stream().allMatch(JobPlan.ShuffleInput.class::isInstance);
        if (!(fixed || sink.numbered()) || read.source() instanceof StagePipeline.Numbered) {
            return read;
        }
        List<JobPlan.Input> inputs = new ArrayList<>(read.inputs());
        inputs.add(new JobPlan.SliceInput(StagePipeline.Numbered.slices(partitions)));
        return new Read(inputs, new StagePipeline.Numbered(read.source()), read.op(), read.from());
    }
}
