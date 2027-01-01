package io.fginc.legio.dataset.api;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.function.BinaryOperator;

/**
 * The lineage of a dataset: how to compute it from its sources. Immutable; building it computes
 * nothing. {@link StagePlanner} cuts it into stages at each {@link Exchange} and {@link Join}, and before the small side
 * of each {@link BroadcastJoin}.
 */
sealed interface DatasetPlan {

    /** Number of partitions of the dataset. */
    int partitions();

    /** The partitioning of a shuffle of this dataset when none is given. */
    Partitioning defaultPartitioning();

    /**
     * How the entries are already spread over the partitions, by key: an entry is in the partition
     * its key has in this partitioning. {@code null} when unknown, or when the elements are not
     * entries. {@link StagePlanner} reads such a dataset in place instead of shuffling it again.
     */
    Partitioning partitionedBy();

    /**
     * The entries of a map, one partition per partition of the cluster; elements are entries.
     *
     * @param keys the stored keys read, {@code null} for every entry
     */
    record MapSource(String map, int partitions, List<byte[]> keys) implements DatasetPlan {
        MapSource(String map, int partitions) {
            this(map, partitions, null);
        }

        @Override
        public Partitioning defaultPartitioning() {
            return Partitioning.likeMaps();
        }

        @Override
        public Partitioning partitionedBy() {
            return Partitioning.likeMaps();
        }
    }

    /** Elements given by the application, serialized, one list per partition. */
    record SliceSource(List<List<byte[]>> slices) implements DatasetPlan {
        public SliceSource {
            slices = slices.stream().map(List::copyOf).toList();
        }

        @Override
        public int partitions() {
            return slices.size();
        }

        @Override
        public Partitioning defaultPartitioning() {
            return Partitioning.hash(slices.size());
        }

        @Override
        public Partitioning partitionedBy() {
            return null;
        }
    }

    /** A partition-wise transformation of {@code parent}: no shuffle. */
    record Narrow(DatasetPlan parent, Op op) implements DatasetPlan {
        @Override
        public int partitions() {
            return parent.partitions();
        }

        @Override
        public Partitioning defaultPartitioning() {
            return parent.defaultPartitioning();
        }

        /** The parent's when {@code op} keeps every key where it is. */
        @Override
        public Partitioning partitionedBy() {
            return op.keepsKeys() ? parent.partitionedBy() : null;
        }
    }

    /** Both streams are sent to the same number of output partitions without grouping values. */
    record Union(DatasetPlan left, DatasetPlan right) implements DatasetPlan {
        @Override
        public int partitions() {
            return Math.max(left.partitions(), right.partitions());
        }

        @Override
        public Partitioning defaultPartitioning() {
            return Partitioning.hash(partitions());
        }

        @Override
        public Partitioning partitionedBy() {
            return null;
        }
    }

    /** Plain elements shuffled without any grouping guarantee for subsequent key operations. */
    record Redistribute(DatasetPlan parent, int partitions) implements DatasetPlan {
        public Redistribute {
            if (partitions < 1) {
                throw new IllegalArgumentException("A shuffle has at least one partition: " + partitions);
            }
        }

        @Override
        public Partitioning defaultPartitioning() {
            return Partitioning.hash(partitions);
        }

        @Override
        public Partitioning partitionedBy() {
            return null;
        }
    }

    /** {@code parent}'s entries shuffled by key, then combined per key. */
    record Exchange(DatasetPlan parent, Partitioning partitioning, int partitions, Combine combine)
            implements DatasetPlan {
        @Override
        public Partitioning defaultPartitioning() {
            return partitioning;
        }

        @Override
        public Partitioning partitionedBy() {
            return partitioning;
        }
    }

    enum JoinKind {
        INNER("join"),
        LEFT("left join"),
        FULL("full join");

        final String description;

        JoinKind(String description) {
            this.description = description;
        }
    }

    /** Two keyed datasets read in the same partitioning. */
    record Join(DatasetPlan left, DatasetPlan right, Partitioning partitioning, int partitions, JoinKind kind)
            implements DatasetPlan {
        @Override
        public Partitioning defaultPartitioning() {
            return partitioning;
        }

        @Override
        public Partitioning partitionedBy() {
            return partitioning;
        }
    }

    /**
     * Two keyed datasets, {@code right} copied whole to the members that compute {@code left}, whose entries stay where
     * they are.
     *
     * @param kind not {@link JoinKind#FULL}: no task knows which entries of {@code right} matched nowhere
     */
    record BroadcastJoin(DatasetPlan left, DatasetPlan right, JoinKind kind, BroadcastLimit limit)
            implements DatasetPlan {
        @Override
        public int partitions() {
            return left.partitions();
        }

        @Override
        public Partitioning defaultPartitioning() {
            return left.defaultPartitioning();
        }

        @Override
        public Partitioning partitionedBy() {
            return left.partitionedBy();
        }

        /** The same join by shuffles, with as many partitions, spread by key at least as {@link #partitionedBy} says. */
        Join shuffled() {
            Partitioning spread = left.partitionedBy();
            return new Join(
                    left,
                    right,
                    spread != null ? spread : Partitioning.hash(left.partitions()),
                    left.partitions(),
                    kind);
        }
    }

    /**
     * A transformation of one partition's elements, run where the partition is computed. Ops that
     * follow each other without a shuffle are fused into one pass.
     */
    interface Op extends Serializable {

        Iterator<Object> apply(Iterator<Object> elements) throws Exception;

        /** One word for {@code explain()}, such as {@code map} or {@code filter}. */
        String name();

        /**
         * Whether every element it outputs is an entry of its input, or that entry with another
         * value: the keys stay in their partition, so the partitioning of the input still holds.
         */
        default boolean keepsKeys() {
            return false;
        }

        /** {@code this}, then {@code next}. */
        default Op then(Op next) {
            List<Op> ops = new ArrayList<>();
            if (this instanceof Chain(List<Op> mine)) {
                ops.addAll(mine);
            } else {
                ops.add(this);
            }
            if (next instanceof Chain(List<Op> theirs)) {
                ops.addAll(theirs);
            } else {
                ops.add(next);
            }
            return new Chain(ops);
        }
    }

    /** Ops applied one after the other. */
    record Chain(List<Op> ops) implements Op {
        public Chain {
            ops = List.copyOf(ops);
        }

        @Override
        public Iterator<Object> apply(Iterator<Object> elements) throws Exception {
            Iterator<Object> result = elements;
            for (Op op : ops) {
                result = op.apply(result);
            }
            return result;
        }

        @Override
        public String name() {
            return String.join(" → ", ops.stream().map(Op::name).toList());
        }

        @Override
        public boolean keepsKeys() {
            return ops.stream().allMatch(Op::keepsKeys);
        }
    }

    /** What a shuffle does with the values of each key. */
    sealed interface Combine extends Serializable {}

    /** Nothing: every entry goes through. */
    record Keep() implements Combine {}

    /**
     * One value per key, folded by {@code function} on both sides of the shuffle. A null value, or a
     * fold that gives null, fails the task: a map holds no null, and a key must not vanish.
     */
    record Reduce(BinaryOperator<Object> function) implements Combine {
        public Reduce {
            Objects.requireNonNull(function, "function");
            if (!(function instanceof NonNullFold)) {
                function = new NonNullFold(function);
            }
        }
    }

    /** {@code function}, refusing nulls with a message that says where they come from. */
    record NonNullFold(BinaryOperator<Object> function) implements BinaryOperator<Object>, Serializable {
        @Override
        public Object apply(Object left, Object right) {
            Object folded = function.apply(nonNull(left), nonNull(right));
            if (folded == null) {
                throw new NullPointerException("The reduceByKey function returned null");
            }
            return folded;
        }

        static Object nonNull(Object value) {
            if (value == null) {
                throw new NullPointerException("reduceByKey cannot fold a null value");
            }
            return value;
        }
    }

    /** One list of all the values per key. */
    record Group() implements Combine {}

    // --- caching ---

    /**
     * {@code parent}, stored in the cluster by the first job that computes it and read back by the
     * next ones ({@link DatasetCache}); each element stays in its partition.
     *
     * @param id the cache's id, unique in the cluster
     */
    record Cached(DatasetPlan parent, String id) implements DatasetPlan {
        @Override
        public int partitions() {
            return parent.partitions();
        }

        @Override
        public Partitioning defaultPartitioning() {
            return parent.defaultPartitioning();
        }

        @Override
        public Partitioning partitionedBy() {
            return parent.partitionedBy();
        }
    }

    // --- external sources ---

    /**
     * The elements of a {@link DataSource}, one partition per split (one empty partition for no
     * split), read on the members.
     *
     * @param splits each split as a {@link io.fginc.legio.dataset.api.SplitRecords} record
     * @param filter what the source applies itself, {@code null} for nothing
     */
    record SourceRead(DataSource<?, ?> source, List<byte[]> splits, Filter filter) implements DatasetPlan {
        public SourceRead {
            splits = List.copyOf(splits);
        }

        @Override
        public int partitions() {
            return Math.max(1, splits.size());
        }

        @Override
        public Partitioning defaultPartitioning() {
            return Partitioning.hash(partitions());
        }

        @Override
        public Partitioning partitionedBy() {
            return null;
        }

        /** The same source, also applying {@code more}. */
        SourceRead where(Filter more) {
            return new SourceRead(source, splits, filter == null ? more : Filter.and(filter, more));
        }
    }
}
