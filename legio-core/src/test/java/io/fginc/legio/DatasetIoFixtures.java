package io.fginc.legio;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.DataSource;
import io.fginc.legio.dataset.api.Filter;
import io.fginc.legio.dataset.api.Row;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A source and a sink kept in this JVM, for the tests of external sources and sinks: what they did
 * is recorded per run, under a name the test chooses.
 */
public final class DatasetIoFixtures {

    static final List<String> COLUMNS = List.of("n", "group", "reader");

    /** Per run: the filter each split was read with ({@code "none"} for none), by split. */
    static final Map<String, Map<Integer, String>> PUSHED = new ConcurrentHashMap<>();
    /** Per run: the uuid of the member that read each split, the last read only. */
    static final Map<String, Map<Integer, String>> READ_BY = new ConcurrentHashMap<>();
    /** Per run: the uuids of the members that read each split, every read, in the order they began. */
    static final Map<String, Map<Integer, List<String>>> READERS = new ConcurrentHashMap<>();
    /** Per run: the rows committed for each partition. */
    static final Map<String, Map<Integer, List<Row>>> COMMITTED = new ConcurrentHashMap<>();
    /** Per run: the uuid of the member that committed each partition. */
    static final Map<String, Map<Integer, String>> COMMITTED_BY = new ConcurrentHashMap<>();
    /** Per run: how many times a partition was written, committed or not. */
    static final Map<String, AtomicInteger> ATTEMPTS = new ConcurrentHashMap<>();
    /** Per run: the calls to prepare and commit, in order. */
    static final Map<String, List<String>> LIFECYCLE = new ConcurrentHashMap<>();
    /** Per run: how many splits were read, counting every read. */
    static final Map<String, AtomicInteger> READS = new ConcurrentHashMap<>();

    private DatasetIoFixtures() {}

    /** Forgets what run {@code run} did. */
    public static void forget(String run) {
        PUSHED.remove(run);
        READ_BY.remove(run);
        READERS.remove(run);
        COMMITTED.remove(run);
        COMMITTED_BY.remove(run);
        ATTEMPTS.remove(run);
        LIFECYCLE.remove(run);
        READS.remove(run);
    }

    /** How many splits {@code run} read, counting every read of a split. */
    public static int reads(String run) {
        AtomicInteger reads = READS.get(run);
        return reads == null ? 0 : reads.get();
    }

    /** The member uuid that read each split of {@code run}: the last one, when a split was read again. */
    public static Map<Integer, String> readBy(String run) {
        return READ_BY.getOrDefault(run, Map.of());
    }

    /**
     * The member uuids that read each split of {@code run}, in the order the reads began: a split read
     * again (a copy of a late task, a task run again after a crash) names several.
     */
    public static Map<Integer, List<String>> readers(String run) {
        Map<Integer, List<String>> readers = READERS.getOrDefault(run, Map.of());
        Map<Integer, List<String>> copy = new TreeMap<>();
        readers.forEach((split, members) -> {
            synchronized (members) {
                copy.put(split, List.copyOf(members));
            }
        });
        return copy;
    }

    /** The rows committed by {@code run}, by partition. */
    public static Map<Integer, List<Row>> committed(String run) {
        return COMMITTED.getOrDefault(run, Map.of());
    }

    /** The uuid of the member that committed each partition of {@code run}. */
    public static Map<Integer, String> committedBy(String run) {
        return COMMITTED_BY.getOrDefault(run, Map.of());
    }

    /** How many partitions {@code run} wrote, counting retries. */
    public static int attempts(String run) {
        AtomicInteger attempts = ATTEMPTS.get(run);
        return attempts == null ? 0 : attempts.get();
    }

    /**
     * A split of {@link Numbers}: the numbers {@code [from, to)}.
     *
     * @param preferredMembers the members that read it best
     */
    public record Range(int index, int from, int to, List<String> preferredMembers) implements DataSource.Split {}

    /**
     * The numbers {@code [0, count * perSplit)} as rows {@code (n, group = n % 10, reader)}, {@code count}
     * splits of {@code perSplit} numbers; {@code reader} is the uuid of the member that read it.
     * Applies the filters on column {@code n} itself.
     *
     * @param preferred for split {@code i}, {@code preferred.get(i % preferred.size())}; none when empty
     */
    public record Numbers(String run, int count, int perSplit, List<String> preferred)
            implements DataSource<Row, Range> {

        @Override
        public List<Range> splits() {
            List<Range> ranges = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                List<String> members = preferred.isEmpty() ? List.of() : List.of(preferred.get(i % preferred.size()));
                ranges.add(new Range(i, i * perSplit, (i + 1) * perSplit, members));
            }
            return ranges;
        }

        @Override
        public Iterator<Row> read(Range split, Filter filter, TaskContext task) {
            READS.computeIfAbsent(run, r -> new AtomicInteger()).incrementAndGet();
            PUSHED.computeIfAbsent(run, r -> new ConcurrentHashMap<>())
                    .put(split.index(), filter == null ? "none" : filter.toString());
            READ_BY.computeIfAbsent(run, r -> new ConcurrentHashMap<>())
                    .put(split.index(), task.member().uuid());
            List<String> readers = READERS.computeIfAbsent(run, r -> new ConcurrentHashMap<>())
                    .computeIfAbsent(split.index(), i -> new ArrayList<>());
            synchronized (readers) {
                readers.add(task.member().uuid());
            }
            List<Row> rows = new ArrayList<>();
            for (int n = split.from(); n < split.to(); n++) {
                Row row = Row.of(COLUMNS, n, "g" + n % 10, task.member().uuid());
                if (filter == null || filter.test(row)) {
                    rows.add(row);
                }
            }
            return rows.iterator();
        }

        @Override
        public boolean accepts(Filter filter) {
            return filter.columns().equals(Set.of("n"));
        }

        @Override
        public String describe() {
            return "numbers (" + count + " splits)";
        }
    }

    /** Commits each partition's rows once, in memory: the first attempt to finish wins. */
    public record Memory(String run) implements DataSink<Row> {

        @Override
        public void prepare(String writeId, int partitions) {
            LIFECYCLE.computeIfAbsent(run, r -> new ArrayList<>()).add("prepare " + partitions);
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> elements, TaskContext task) {
            ATTEMPTS.computeIfAbsent(run, r -> new AtomicInteger()).incrementAndGet();
            Map<Integer, List<Row>> committed = COMMITTED.computeIfAbsent(run, r -> new ConcurrentHashMap<>());
            if (committed.containsKey(partition)) {
                return;
            }
            List<Row> rows = new ArrayList<>();
            elements.forEachRemaining(rows::add);
            if (committed.putIfAbsent(partition, rows) == null) {
                COMMITTED_BY
                        .computeIfAbsent(run, r -> new ConcurrentHashMap<>())
                        .put(partition, task.member().uuid());
            }
        }

        @Override
        public void commit(String writeId, int partitions) {
            LIFECYCLE.computeIfAbsent(run, r -> new ArrayList<>()).add("commit " + partitions);
        }
    }
}
