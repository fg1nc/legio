package io.fginc.legio.dataset.api;

import io.fginc.legio.AffinityKey;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.StoredKeys;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.DatasetPlan.JoinKind;
import io.fginc.legio.spi.Serializer;
import java.io.Serializable;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The code of one stage, as its tasks run it: read the inputs ({@link Source}), transform the
 * elements ({@link DatasetPlan.Op}), hand them on ({@link Sink}). Sent to the members with Java
 * serialization; elements cross the network through the node's {@link Serializer}.
 *
 * <p>Keyed elements are {@link Map.Entry} instances. Keys are compared by their serialized form,
 * as map keys are.
 *
 * @param op {@code null} when the stage only moves its input
 */
record StagePipeline(Source source, DatasetPlan.Op op, Sink sink) implements Serializable {

    /**
     * What a task has around it while it runs.
     *
     * @param partition the partition computed, when the stage gives it ({@link Numbered}); -1 otherwise
     */
    record Context(Serializer serializer, LegioNode legio, int partition) {
        Context(Serializer serializer, LegioNode legio) {
            this(serializer, legio, -1);
        }
    }

    /** Runs the stage over one partition. */
    void run(List<Iterator<Record>> inputs, RecordSink output, Context context) throws Exception {
        Source from = source;
        if (source instanceof Numbered(Source inner)) {
            // At the top of the stage: the sink is given the partition number too.
            context = Numbered.numbered(inputs, context);
            inputs = inputs.subList(0, inputs.size() - 1);
            from = inner;
        }
        Iterator<Object> opened = from.open(inputs, context);
        try {
            Iterator<Object> elements = op == null ? opened : op.apply(opened);
            sink.drain(elements, output, context);
        } finally {
            if (opened instanceof AutoCloseable closeable) {
                closeable.close();
            }
        }
    }

    // --- sources ------------------------------------------------------------------------------

    /** Turns a stage's input records into elements. */
    sealed interface Source extends Serializable {
        Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) throws Exception;

        /** {@link #open(List, Serializer)}, for a source that needs more of the task's context. */
        default Iterator<Object> open(List<Iterator<Record>> inputs, Context context) throws Exception {
            return open(inputs, context.serializer());
        }
    }

    /** Map entries: one input of (key, value) records. */
    record Entries() implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            return map(inputs.getFirst(), r -> entry(serializer, r));
        }
    }

    /** Plain elements: only the value of each record matters. */
    record Values() implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            return map(inputs.getFirst(), r -> serializer.fromBytes(r.value()));
        }
    }

    /** Two round-robin shuffle inputs, read without buffering either side. */
    record Concatenated() implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            Iterator<Record> left = inputs.getFirst();
            Iterator<Record> right = inputs.get(1);
            return new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return left.hasNext() || right.hasNext();
                }

                @Override
                public Object next() {
                    return serializer.fromBytes(
                            (left.hasNext() ? left : right).next().value());
                }
            };
        }
    }

    /**
     * One shuffle input, combined per key. Sorted input ({@link SortedRecords}) is combined as it
     * streams by, one key at a time; other input is gathered by key first.
     */
    record Shuffled(DatasetPlan.Combine combine) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            Iterator<Record> records = inputs.getFirst();
            if (records instanceof SortedRecords sorted) {
                return switch (combine) {
                    case DatasetPlan.Keep keep -> map(records, r -> entry(serializer, r));
                    case DatasetPlan.Reduce(BinaryOperator<Object> function) ->
                        new KeyRuns(sorted, serializer, v -> v, function);
                    case DatasetPlan.Group group ->
                        new KeyRuns(sorted, serializer, StagePipeline::newList, (list, v) -> {
                            @SuppressWarnings("unchecked")
                            List<Object> values = (List<Object>) list;
                            values.add(v);
                            return values;
                        });
                };
            }
            return switch (combine) {
                case DatasetPlan.Keep keep -> map(records, r -> entry(serializer, r));
                case DatasetPlan.Reduce(BinaryOperator<Object> function) -> {
                    Map<ByteBuffer, Object[]> reduced = new LinkedHashMap<>();
                    records.forEachRemaining(r -> {
                        Object value = serializer.fromBytes(r.value());
                        Object[] slot = reduced.get(ByteBuffer.wrap(r.key()));
                        if (slot == null) {
                            reduced.put(
                                    ByteBuffer.wrap(r.key()),
                                    new Object[] {StoredKeys.decode(serializer, r.key()), value});
                        } else {
                            slot[1] = function.apply(slot[1], value);
                        }
                    });
                    yield map(reduced.values().iterator(), slot -> new SimpleImmutableEntry<>(slot[0], slot[1]));
                }
                case DatasetPlan.Group group -> {
                    Map<ByteBuffer, Object[]> grouped = groupByKey(records, serializer);
                    yield map(grouped.values().iterator(), slot -> new SimpleImmutableEntry<>(slot[0], slot[1]));
                }
            };
        }
    }

    /**
     * Two shuffle inputs of the same partitioning: join their entries by key. Two
     * sorted inputs are merged, holding the left values of one key at a time; otherwise the left
     * side is gathered by key first.
     */
    record Joined(JoinKind kind) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            if (inputs.get(0) instanceof SortedRecords left && inputs.get(1) instanceof SortedRecords right) {
                return new MergeJoin(left, right, serializer, kind);
            }
            HashJoin join = new HashJoin(kind, groupByKey(inputs.get(0), serializer));
            inputs.get(1)
                    .forEachRemaining(r -> join.right(
                            ByteBuffer.wrap(r.key()),
                            () -> StoredKeys.decode(serializer, r.key()),
                            () -> serializer.fromBytes(r.value())));
            return join.finish();
        }
    }

    /**
     * Two keyed datasets already spread the same way, each read in place with its
     * own narrow transformations: the stage's first inputs are the left side's, the others the right
     * side's.
     */
    record JoinedInPlace(Side left, Side right, JoinKind kind) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) throws Exception {
            return open(inputs, new Context(serializer, null));
        }

        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Context context) throws Exception {
            Serializer serializer = context.serializer();
            Map<ByteBuffer, Object[]> grouped = new LinkedHashMap<>();
            Iterator<Object> leftEntries = left.open(inputs.subList(0, left.inputs()), context);
            while (leftEntries.hasNext()) {
                Map.Entry<?, ?> e = entryOf(leftEntries.next());
                Object[] slot = grouped.computeIfAbsent(ByteBuffer.wrap(serializer.toBytes(e.getKey())), k ->
                        new Object[] {e.getKey(), new ArrayList<>()});
                @SuppressWarnings("unchecked")
                List<Object> values = (List<Object>) slot[1];
                values.add(e.getValue());
            }
            Iterator<Object> rightEntries =
                    right.open(inputs.subList(left.inputs(), left.inputs() + right.inputs()), context);
            HashJoin join = new HashJoin(kind, grouped);
            while (rightEntries.hasNext()) {
                Map.Entry<?, ?> e = entryOf(rightEntries.next());
                join.right(ByteBuffer.wrap(serializer.toBytes(e.getKey())), e::getKey, e::getValue);
            }
            return join.finish();
        }
    }

    /**
     * The stage's last input, {@link LookupRecords all of one side}, joined to the entries of the other side as they
     * stream by.
     */
    record JoinedWithBroadcast(Side large, JoinKind kind) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) throws Exception {
            return open(inputs, new Context(serializer, null));
        }

        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Context context) throws Exception {
            Iterator<Object> source = large.source().open(inputs.subList(0, large.inputs()), context);
            Iterator<Object> entries = large.op() == null ? source : large.op().apply(source);
            return new BroadcastJoin(source, entries, (LookupRecords) inputs.getLast(), context.serializer(), kind);
        }
    }

    /** Holds the matches of one large entry at a time; closes what reads the large side. */
    private static final class BroadcastJoin implements Iterator<Object>, AutoCloseable {
        private final Iterator<Object> source;
        private final Iterator<Object> entries;
        private final LookupRecords small;
        private final Serializer serializer;
        private final JoinKind kind;
        private Map.Entry<?, ?> entry;
        private Iterator<byte[]> matches = Collections.emptyIterator();

        BroadcastJoin(
                Iterator<Object> source,
                Iterator<Object> entries,
                LookupRecords small,
                Serializer serializer,
                JoinKind kind) {
            this.source = source;
            this.entries = entries;
            this.small = small;
            this.serializer = serializer;
            this.kind = kind;
        }

        @Override
        public boolean hasNext() {
            while (!matches.hasNext()) {
                if (entry != null && kind == JoinKind.LEFT) {
                    return true;
                }
                if (!entries.hasNext()) {
                    return false;
                }
                Map.Entry<?, ?> next = entryOf(entries.next());
                matches = small.values(StoredKeys.encode(serializer, next.getKey()))
                        .iterator();
                entry = matches.hasNext() || kind == JoinKind.LEFT ? next : null;
            }
            return true;
        }

        @Override
        public Object next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Map.Entry<?, ?> current = entry;
            if (!matches.hasNext()) {
                entry = null;
                return leftOnly(kind, current.getKey(), current.getValue());
            }
            Object value = serializer.fromBytes(matches.next());
            if (!matches.hasNext()) {
                entry = null;
            }
            return pair(kind, current.getKey(), current.getValue(), value);
        }

        @Override
        public void close() {
            closeReader(source);
        }
    }

    private static Object pair(JoinKind kind, Object key, Object left, Object right) {
        return new SimpleImmutableEntry<>(
                key,
                new KeyedDataset.Joined<>(
                        kind == JoinKind.FULL ? KeyedDataset.Side.of(left) : left,
                        kind == JoinKind.INNER ? right : KeyedDataset.Side.of(right)));
    }

    private static Object leftOnly(JoinKind kind, Object key, Object left) {
        return new SimpleImmutableEntry<>(
                key,
                new KeyedDataset.Joined<>(
                        kind == JoinKind.FULL ? KeyedDataset.Side.of(left) : left, KeyedDataset.Side.absent()));
    }

    private static Object rightOnly(Object key, Object right) {
        return new SimpleImmutableEntry<>(
                key, new KeyedDataset.Joined<>(KeyedDataset.Side.absent(), KeyedDataset.Side.of(right)));
    }

    /** Unsorted and in-place joins keep every left value until all matching right entries have arrived. */
    private static final class HashJoin {
        private final JoinKind kind;
        private final Map<ByteBuffer, Object[]> left;
        private final HashSet<ByteBuffer> matched;
        private final List<Object> rows = new ArrayList<>();

        HashJoin(JoinKind kind, Map<ByteBuffer, Object[]> left) {
            this.kind = kind;
            this.left = left;
            this.matched = kind == JoinKind.INNER ? null : new HashSet<>();
        }

        /** Decode the right key only for a right-only row, and its value only for rows we emit. */
        void right(ByteBuffer bytes, Supplier<Object> key, Supplier<Object> value) {
            Object[] slot = left.get(bytes);
            if (slot == null) {
                if (kind == JoinKind.FULL) rows.add(rightOnly(key.get(), value.get()));
                return;
            }
            if (matched != null) matched.add(bytes);
            Object right = value.get();
            for (Object v : (List<?>) slot[1]) {
                rows.add(pair(kind, slot[0], v, right));
            }
        }

        Iterator<Object> finish() {
            if (matched != null) {
                left.forEach((bytes, slot) -> {
                    if (!matched.contains(bytes)) {
                        for (Object v : (List<?>) slot[1]) {
                            rows.add(leftOnly(kind, slot[0], v));
                        }
                    }
                });
            }
            return rows.iterator();
        }
    }

    /**
     * One side of a {@link JoinedInPlace}: how it reads its inputs, and the narrow ops on its way.
     *
     * @param op     {@code null} for none
     * @param inputs how many of the stage's inputs are this side's
     */
    record Side(Source source, DatasetPlan.Op op, int inputs) implements Serializable {
        Iterator<Object> open(List<Iterator<Record>> own, Context context) throws Exception {
            Iterator<Object> elements = source.open(own, context);
            return op == null ? elements : op.apply(elements);
        }
    }

    // --- sinks --------------------------------------------------------------------------------

    /** Where a stage's elements go. */
    sealed interface Sink extends Serializable {
        void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception;

        /** Whether it needs {@link Context#partition()}: the planner then gives the stage the partition numbers. */
        default boolean numbered() {
            return false;
        }
    }

    /** A local rank lets adaptive execution split a large bucket even for identical values. */
    record ToRoundRobin() implements Sink {
        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            long rank = 0;
            while (elements.hasNext()) {
                output.add(
                        ByteBuffer.allocate(Long.BYTES).putLong(rank++).array(),
                        context.serializer().toBytes(elements.next()));
            }
        }
    }

    /**
     * Into a shuffle: elements are entries; {@link DatasetPlan.Reduce} folds the values of a key before
     * sending. A key travels as a map stores it ({@link StoredKeys}), so that an {@link AffinityKey}
     * goes to the partition it has in the maps. The fold holds at most {@link #COMBINED_KEYS} keys:
     * beyond, what it holds is sent and it starts again, and the reduce side folds the parts.
     */
    record ToShuffle(DatasetPlan.Combine combine) implements Sink {
        static final int COMBINED_KEYS = 100_000;

        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            Serializer serializer = context.serializer();
            if (combine instanceof DatasetPlan.Reduce(BinaryOperator<Object> function)) {
                Map<ByteBuffer, Object> reduced = new LinkedHashMap<>();
                while (elements.hasNext()) {
                    Map.Entry<?, ?> e = entryOf(elements.next());
                    reduced.merge(
                            ByteBuffer.wrap(StoredKeys.encode(serializer, e.getKey())),
                            DatasetPlan.NonNullFold.nonNull(e.getValue()),
                            function);
                    if (reduced.size() >= COMBINED_KEYS) {
                        send(reduced, output, serializer);
                    }
                }
                send(reduced, output, serializer);
                return;
            }
            while (elements.hasNext()) {
                Map.Entry<?, ?> e = entryOf(elements.next());
                output.add(StoredKeys.encode(serializer, e.getKey()), serializer.toBytes(e.getValue()));
            }
        }

        private static void send(Map<ByteBuffer, Object> reduced, RecordSink output, Serializer serializer)
                throws Exception {
            for (Map.Entry<ByteBuffer, Object> e : reduced.entrySet()) {
                output.add(e.getKey().array(), serializer.toBytes(e.getValue()));
            }
            reduced.clear();
        }
    }

    /**
     * Every element, to the submitter. An entry travels as its key and value and comes back as a
     * plain entry; another element travels as a value.
     */
    record Collect() implements Sink {
        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            Serializer serializer = context.serializer();
            while (elements.hasNext()) {
                Object element = elements.next();
                if (element instanceof Map.Entry<?, ?> e) {
                    output.add(serializer.toBytes(e.getKey()), serializer.toBytes(e.getValue()));
                } else {
                    output.add(null, serializer.toBytes(element));
                }
            }
        }
    }

    /** The worst candidate is at the head, so a better one can replace it in logarithmic time. */
    record TakeOrdered(int limit, Dataset.Comparator<Object> comparator) implements Sink {
        // A wrapper allows a comparator that orders null elements.
        private record Candidate(Object value) {}

        private PriorityQueue<Candidate> select(Iterator<Object> elements) {
            var kept = new PriorityQueue<Candidate>((a, b) -> comparator.compare(b.value(), a.value()));
            while (elements.hasNext()) {
                Object value = elements.next();
                if (kept.size() == limit) {
                    if (comparator.compare(value, kept.element().value()) >= 0) {
                        continue;
                    }
                    kept.remove();
                }
                kept.add(new Candidate(value));
            }
            return kept;
        }

        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            var kept = select(elements);
            List<Object> descending = new ArrayList<>(kept.size());
            while (!kept.isEmpty()) {
                descending.add(kept.remove().value());
            }
            new Collect().drain(descending.reversed().iterator(), output, context);
        }
    }

    /** Send only the local candidates, in any order, to the single merge task. */
    record ToCandidates(TakeOrdered order) implements Sink {
        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            var candidates = map(order.select(elements).iterator(), TakeOrdered.Candidate::value);
            // Shuffle keys cannot be null. Reserve the empty key for plain values and pad entry
            // keys by one byte, even when the serializer itself can produce an empty key.
            new Collect()
                    .drain(
                            candidates,
                            (key, value) ->
                                    output.add(key == null ? new byte[0] : Arrays.copyOf(key, key.length + 1), value),
                            context);
        }
    }

    /** Undo the key framing of {@link ToCandidates}, streaming the candidates into the final heap. */
    record Candidates() implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            return map(inputs.getFirst(), record -> {
                Object value = serializer.fromBytes(record.value());
                byte[] key = record.key();
                return key.length == 0
                        ? value
                        : new SimpleImmutableEntry<>(serializer.fromBytes(Arrays.copyOf(key, key.length - 1)), value);
            });
        }
    }

    /** The number of elements of the partition. */
    record Count() implements Sink {
        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            long count = 0;
            while (elements.hasNext()) {
                elements.next();
                count++;
            }
            output.add(null, context.serializer().toBytes(count));
        }
    }

    /** The partition's elements folded by {@code function}; nothing for an empty partition. */
    record Fold(BinaryOperator<Object> function) implements Sink {
        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            if (!elements.hasNext()) {
                return;
            }
            Object total = elements.next();
            while (elements.hasNext()) {
                total = function.apply(total, elements.next());
            }
            output.add(null, context.serializer().toBytes(total));
        }
    }

    /** Gives each element to {@code action}, on the member that computes it; nothing comes back. */
    record ForEach(Consumer<Object> action) implements Sink {
        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) {
            elements.forEachRemaining(action);
        }
    }

    /** Writes the entries into map {@code map}, in batches; nothing comes back. */
    record SaveToMap(String map) implements Sink {
        private static final int BATCH = 1000;

        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) {
            LegioMap<Object, Object> target = context.legio().memberMap(map);
            Map<Object, Object> batch = new LinkedHashMap<>();
            while (elements.hasNext()) {
                Map.Entry<?, ?> e = entryOf(elements.next());
                batch.put(e.getKey(), e.getValue());
                if (batch.size() == BATCH) {
                    target.putAll(batch);
                    batch.clear();
                }
            }
            target.putAll(batch);
        }
    }

    // --- helpers ------------------------------------------------------------------------------

    private static Map.Entry<?, ?> entryOf(Object element) {
        if (element instanceof Map.Entry<?, ?> e) {
            return e;
        }
        throw new IllegalArgumentException("A keyed dataset holds Map.Entry elements, not "
                + (element == null ? "null" : element.getClass().getName()));
    }

    private static Object entry(Serializer serializer, Record r) {
        return new SimpleImmutableEntry<>(StoredKeys.decode(serializer, r.key()), serializer.fromBytes(r.value()));
    }

    /** Key bytes → {key, list of values}, in the order keys first appear. */
    private static Map<ByteBuffer, Object[]> groupByKey(Iterator<Record> records, Serializer serializer) {
        Map<ByteBuffer, Object[]> grouped = new LinkedHashMap<>();
        records.forEachRemaining(r -> {
            Object[] slot = grouped.computeIfAbsent(ByteBuffer.wrap(r.key()), k ->
                    new Object[] {StoredKeys.decode(serializer, r.key()), new ArrayList<>()});
            @SuppressWarnings("unchecked")
            List<Object> values = (List<Object>) slot[1];
            values.add(serializer.fromBytes(r.value()));
        });
        return grouped;
    }

    private static Object newList(Object first) {
        List<Object> values = new ArrayList<>();
        values.add(first);
        return values;
    }

    /**
     * One entry per key of sorted records: the key's first value through {@code first}, then each
     * next value folded in by {@code add}. Holds one key's values at a time.
     */
    private static final class KeyRuns implements Iterator<Object> {
        private final Iterator<Record> records;
        private final Serializer serializer;
        private final Function<Object, Object> first;
        private final BinaryOperator<Object> add;
        private Record pending;

        KeyRuns(
                Iterator<Record> records,
                Serializer serializer,
                Function<Object, Object> first,
                BinaryOperator<Object> add) {
            this.records = records;
            this.serializer = serializer;
            this.first = first;
            this.add = add;
            this.pending = records.hasNext() ? records.next() : null;
        }

        @Override
        public boolean hasNext() {
            return pending != null;
        }

        @Override
        public Object next() {
            if (pending == null) {
                throw new NoSuchElementException();
            }
            byte[] key = pending.key();
            Object value = first.apply(serializer.fromBytes(pending.value()));
            pending = null;
            while (records.hasNext()) {
                Record r = records.next();
                if (!Arrays.equals(r.key(), key)) {
                    pending = r;
                    break;
                }
                value = add.apply(value, serializer.fromBytes(r.value()));
            }
            return new SimpleImmutableEntry<>(StoredKeys.decode(serializer, key), value);
        }
    }

    /** Walks two sorted inputs in key order, holding one key's left values. */
    private static final class MergeJoin implements Iterator<Object> {
        private final JoinKind kind;
        private final Iterator<Record> left;
        private final Iterator<Record> right;
        private final Serializer serializer;
        private final ArrayDeque<Object> ready = new ArrayDeque<>();
        private Record nextLeft;
        private Record nextRight;
        /** The key whose left values are held, serialized and not; {@code null} between keys. */
        private byte[] groupKey;

        private Object groupObject;
        private final List<Object> group = new ArrayList<>();

        MergeJoin(Iterator<Record> left, Iterator<Record> right, Serializer serializer, JoinKind kind) {
            this.kind = kind;
            this.left = left;
            this.right = right;
            this.serializer = serializer;
            this.nextLeft = left.hasNext() ? left.next() : null;
            this.nextRight = right.hasNext() ? right.next() : null;
        }

        @Override
        public boolean hasNext() {
            while (ready.isEmpty() && (nextRight != null || (kind != JoinKind.INNER && nextLeft != null))) {
                if (groupKey != null && nextRight != null && Arrays.equals(nextRight.key(), groupKey)) {
                    // One right value of the held key: its pairs, handed out before the next is read.
                    Object value = serializer.fromBytes(nextRight.value());
                    for (Object v : group) {
                        ready.add(pair(kind, groupObject, v, value));
                    }
                    nextRight = right.hasNext() ? right.next() : null;
                    continue;
                }
                groupKey = null;
                group.clear();
                if (nextLeft == null && kind != JoinKind.FULL) {
                    return false;
                }
                // Exhaustion on one side leaves only unmatched entries on the other.
                int order = nextLeft == null
                        ? 1
                        : nextRight == null ? -1 : SortedRecords.compare(nextLeft.key(), nextRight.key());
                if (order < 0) {
                    if (kind != JoinKind.INNER) {
                        ready.add(leftOnly(
                                kind,
                                StoredKeys.decode(serializer, nextLeft.key()),
                                serializer.fromBytes(nextLeft.value())));
                    }
                    nextLeft = left.hasNext() ? left.next() : null;
                } else if (order > 0) {
                    if (kind == JoinKind.FULL) {
                        ready.add(rightOnly(
                                StoredKeys.decode(serializer, nextRight.key()),
                                serializer.fromBytes(nextRight.value())));
                    }
                    nextRight = right.hasNext() ? right.next() : null;
                } else {
                    groupKey = nextLeft.key();
                    groupObject = StoredKeys.decode(serializer, groupKey);
                    while (nextLeft != null && Arrays.equals(nextLeft.key(), groupKey)) {
                        group.add(serializer.fromBytes(nextLeft.value()));
                        nextLeft = left.hasNext() ? left.next() : null;
                    }
                }
            }
            return !ready.isEmpty();
        }

        @Override
        public Object next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return ready.poll();
        }
    }

    private static <A> Iterator<Object> map(Iterator<A> source, Function<A, Object> f) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return source.hasNext();
            }

            @Override
            public Object next() {
                return f.apply(source.next());
            }
        };
    }

    // --- caching ---

    /**
     * A partition of a cached dataset, read back: one input, the entries of the cache's map in the
     * cluster partition that holds it ({@link DatasetCache#read}).
     */
    record Stored(String cache) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            return DatasetCache.read(cache, inputs.getFirst(), serializer);
        }
    }

    /**
     * A dataset computed from its lineage and stored on the way, as partition
     * {@link Context#partition()}: always inside a {@link Numbered}, which gives that number.
     */
    record Storing(Side lineage, DatasetCache.Writer writer) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            throw new IllegalStateException("A cache stores a partition knowing its number");
        }

        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Context context) throws Exception {
            if (context.partition() < 0) {
                throw new IllegalStateException("A cache stores a partition knowing its number");
            }
            Iterator<Object> elements = lineage.open(inputs, context);
            return writer.storing(context.partition(), elements, context.serializer());
        }
    }

    // --- partition numbers --------------------------------------------------------------------

    /**
     * {@code inner}, given the number of the partition computed ({@link Context#partition()}) by the
     * last of its inputs: one record, the number in big-endian bytes ({@link #slices}). The planner
     * adds that input for a sink that needs it ({@link Sink#numbered()}) and for a cache being
     * stored ({@link Storing}). At the top of a stage, the sink sees the number too.
     */
    record Numbered(Source inner) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            throw new IllegalStateException("The stage reads the partition number first");
        }

        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Context context) throws Exception {
            return inner.open(inputs.subList(0, inputs.size() - 1), numbered(inputs, context));
        }

        /** {@code context}, with the partition number held by the last of {@code inputs}. */
        static Context numbered(List<Iterator<Record>> inputs, Context context) {
            Iterator<Record> input = inputs.getLast();
            if (!input.hasNext()) {
                throw new IllegalStateException("No partition number in the stage's last input");
            }
            int partition = new BigInteger(input.next().value()).intValueExact();
            return new Context(context.serializer(), context.legio(), partition);
        }

        /** The one-record slices that give each of {@code partitions} partitions its number. */
        static List<List<byte[]>> slices(int partitions) {
            List<List<byte[]>> slices = new ArrayList<>(partitions);
            for (int p = 0; p < partitions; p++) {
                slices.add(List.of(BigInteger.valueOf(p).toByteArray()));
            }
            return slices;
        }
    }

    // --- external sources and sinks -----------------------------------------------------------

    /** What {@link DataSource#read} and {@link DataSink#write} see of the member running them. */
    record Here(LegioNode legio) implements TaskContext {
        @Override
        public Member member() {
            return legio.localMember();
        }

        @Override
        public <K, V> LegioMap<K, V> map(String name) {
            MemberContext.of(legio).requireReadable(name);
            return legio.memberMap(name);
        }
    }

    /**
     * The split of one partition of a {@link DataSource}, read by the source: one input with at most
     * one record, the split framed by {@link SplitRecords}. The iterator returned is
     * {@link AutoCloseable}: it closes the source's reader.
     *
     * @param filter what the source applies itself, {@code null} for nothing
     */
    record Splits(DataSource<?, ?> source, Filter filter) implements Source {
        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Serializer serializer) {
            throw new IllegalStateException("A source reads its splits with the task's context");
        }

        @Override
        public Iterator<Object> open(List<Iterator<Record>> inputs, Context context) throws Exception {
            Iterator<Record> records = inputs.getFirst();
            if (!records.hasNext()) {
                return Collections.emptyIterator();
            }
            Object split = context.serializer()
                    .fromBytes(SplitRecords.payload(records.next().value()));
            @SuppressWarnings("unchecked")
            DataSource<Object, DataSource.Split> reader = (DataSource<Object, DataSource.Split>) source;
            Iterator<Object> read = reader.read((DataSource.Split) split, filter, new Here(context.legio()));
            return new Closing(read == null ? Collections.emptyIterator() : read);
        }
    }

    /** A source's elements, closing its reader once read to the end or closed. */
    private static final class Closing implements Iterator<Object>, AutoCloseable {
        private final Iterator<Object> read;
        private boolean closed;

        Closing(Iterator<Object> read) {
            this.read = read;
        }

        @Override
        public boolean hasNext() {
            if (closed) {
                return false;
            }
            if (read.hasNext()) {
                return true;
            }
            close();
            return false;
        }

        @Override
        public Object next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return read.next();
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                closeReader(read);
            }
        }
    }

    private static void closeReader(Iterator<Object> read) {
        if (read instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new LegioException("Cannot close a source's reader: " + e, e);
            }
        }
    }

    /**
     * The partition's elements, to {@code sink} as partition {@link Context#partition()} of write
     * {@code writeId}; sends back how many elements the partition has.
     *
     * @param chosen whether the application chose the id: another job may then finish this write, and must
     *               put the same elements in the same partitions
     */
    record Write(DataSink<Object> sink, String writeId, boolean chosen) implements Sink {
        @Override
        public boolean numbered() {
            return true;
        }

        @Override
        public void drain(Iterator<Object> elements, RecordSink output, Context context) throws Exception {
            long[] count = {0};
            Iterator<Object> counted = new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return elements.hasNext();
                }

                @Override
                public Object next() {
                    Object next = elements.next();
                    count[0]++;
                    return next;
                }
            };
            sink.write(writeId, context.partition(), counted, new Here(context.legio()));
            // A partition committed earlier is not read by the sink: count it all the same.
            while (counted.hasNext()) {
                counted.next();
            }
            output.add(null, context.serializer().toBytes(count[0]));
        }
    }
}
