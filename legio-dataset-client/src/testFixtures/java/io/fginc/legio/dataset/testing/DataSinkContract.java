package io.fginc.legio.dataset.testing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * The behavior of a {@link DataSink} that is {@linkplain DataSink#repeatable() repeatable}, as JUnit
 * tests: an export run again with its id, after a stop at any point, has one visible effect. To check a
 * sink of {@link Row}s, extend this class and say where it writes:
 *
 * <pre>{@code
 * class MySinkContractTest extends DataSinkContract {
 *     @TempDir Path dir;
 *
 *     protected Destination destination(Interruptions interruptions) throws IOException {
 *         Path out = Files.createTempDirectory(dir, "out");
 *         return new Destination() {
 *             public DataSink<Row> sink() {
 *                 return MySink.to(InterruptedFiles.location(out, interruptions));
 *             }
 *             public List<Row> rows() {
 *                 return readBack(out); // what any reader sees: columns id (Long) and city (String)
 *             }
 *         };
 *     }
 * }
 * }</pre>
 *
 * The methods of the sink are called directly, in the order a job calls them; no cluster runs. The
 * operations of the sink must go through the {@link Interruptions}, or the tests of the stops fail.
 */
public abstract class DataSinkContract {

    /** An empty destination made for one test. */
    public interface Destination {

        /// {@return a sink writing there, new for each run: it keeps nothing of the earlier ones}
        ///
        /// @throws Exception fails the test
        DataSink<Row> sink() throws Exception;

        /// A sink writing there that replaces what another export shows, when the connector has such a mode. What is
        /// replaced must stay until the commit, and its rows must never be seen with those of the new export.
        ///
        /// @return the replacing sink, or `null` when there is no such mode: its tests are then skipped
        /// @throws Exception fails the test
        default DataSink<Row> replacing() throws Exception {
            return null;
        }

        /// {@return the rows any reader sees there now, in any order; none when the destination does not exist yet}
        ///
        /// @throws Exception fails the test
        List<Row> rows() throws Exception;
    }

    private static final String ID = "export-1";
    private static final List<List<Row>> PARTS =
            List.of(rows(0, 3, "Lyon"), rows(10, 2, "Paris"), List.of(), rows(20, 1, "Nantes"));
    private static final List<List<Row>> OTHER = List.of(rows(100, 2, "Lille"), rows(110, 1, "Brest"));

    /// A new, empty destination.
    ///
    /// @param interruptions what the operations of its sinks go through, those of [Destination#rows] excepted
    /// @return the destination
    /// @throws Exception fails the test
    protected abstract Destination destination(Interruptions interruptions) throws Exception;

    /// {@return the member the sink is told it runs on; one without a node by default}
    protected TaskContext task() {
        return new TaskContext() {
            @Override
            public LegioNode legio() {
                throw new UnsupportedOperationException("no node: override task()");
            }

            @Override
            public Member member() {
                return new Member("00000000-0000-0000-0000-000000000000", "localhost", 1, false);
            }

            @Override
            public <K, V> LegioMap<K, V> map(String name) {
                throw new UnsupportedOperationException("no node: override task()");
            }
        };
    }

    @Test
    void theSinkSaysThatItIsRepeatable() throws Exception {
        assertTrue(destination(new Interruptions()).sink().repeatable());
    }

    @Test
    void aRunAfterAStopAtAnyPointCompletesTheExportOnce() throws Exception {
        for (int effect = 1; ; effect++) {
            Interruptions interruptions = new Interruptions();
            Destination destination = destination(interruptions);
            interruptions.stopAfter(effect);
            boolean stopped = stopped(() -> run(destination.sink(), ID, PARTS));
            interruptions.none();
            if (!stopped) {
                assertTrue(effect > PARTS.size(), "the sink does not go through the interruptions");
                assertRows(destination, "without a stop", PARTS);
                return;
            }
            String when = "stopped after effect " + effect;
            assertNoRowTwice(destination, when);
            // A task of the stopped run is still there, then the export runs again, twice.
            destination.sink().prepare(ID, PARTS.size());
            destination.sink().write(ID, 0, PARTS.getFirst().iterator(), task());
            run(destination.sink(), ID, PARTS);
            assertRows(destination, when, PARTS);
            run(destination.sink(), ID, PARTS);
            assertRows(destination, when + ", run a third time", PARTS);
        }
    }

    @Test
    void aSecondStopDuringTheSecondRunChangesNothing() throws Exception {
        for (int first = 1; ; first++) {
            for (int second = 1; ; second++) {
                Interruptions interruptions = new Interruptions();
                Destination destination = destination(interruptions);
                interruptions.stopAfter(first);
                if (!stopped(() -> run(destination.sink(), ID, PARTS))) {
                    return;
                }
                interruptions.stopAfter(second);
                boolean stopped = stopped(() -> run(destination.sink(), ID, PARTS));
                interruptions.none();
                run(destination.sink(), ID, PARTS);
                assertRows(destination, "stopped after effects " + first + " then " + second, PARTS);
                if (!stopped) {
                    break;
                }
            }
        }
    }

    @Test
    void aLostAnswerDoesNotRepeatItsEffect() throws Exception {
        for (int effect = 1; ; effect++) {
            Interruptions interruptions = new Interruptions();
            Destination destination = destination(interruptions);
            interruptions.loseAnswerOf(effect);
            try {
                run(destination.sink(), ID, PARTS);
            } catch (Exception e) {
                assertTrue(interruptions.reached(), "a failure that is not the lost answer: " + e);
            }
            if (!interruptions.reached()) {
                assertTrue(effect > PARTS.size(), "the sink does not go through the interruptions");
                return;
            }
            run(destination.sink(), ID, PARTS);
            assertRows(destination, "answer of effect " + effect + " lost", PARTS);
        }
    }

    @Test
    void aLateAttemptAfterTheCommitChangesNothing() throws Exception {
        Destination destination = destination(new Interruptions());
        run(destination.sink(), ID, PARTS);
        for (int p = 0; p < PARTS.size(); p++) {
            destination.sink().write(ID, p, rows(500 + p, 2, "late").iterator(), task());
        }
        assertRows(destination, "late attempts", PARTS);
        destination.sink().commit(ID, PARTS.size());
        assertRows(destination, "late attempts, then a commit", PARTS);
        run(destination.sink(), ID, PARTS);
        assertRows(destination, "late attempts, then a run", PARTS);
    }

    @Test
    void theFirstAttemptAtAPartitionIsKept() throws Exception {
        Destination destination = destination(new Interruptions());
        DataSink<Row> sink = destination.sink();
        sink.prepare(ID, 1);
        sink.write(ID, 0, rows(0, 2, "first").iterator(), task());
        sink.write(ID, 0, rows(0, 2, "second").iterator(), task());
        run(destination.sink(), ID, List.of(rows(0, 2, "third")));
        assertRows(destination, "three attempts", List.of(rows(0, 2, "first")));
    }

    @Test
    void theSameIdWithAnotherNumberOfPartitionsIsRefused() throws Exception {
        for (boolean finished : new boolean[] {false, true}) {
            Destination destination = destination(new Interruptions());
            destination.sink().prepare(ID, PARTS.size());
            if (finished) {
                run(destination.sink(), ID, PARTS);
            }
            for (int partitions : new int[] {PARTS.size() - 1, PARTS.size() + 1}) {
                assertThrows(
                        Exception.class,
                        () -> destination.sink().prepare(ID, partitions),
                        partitions + " partitions, " + (finished ? "finished" : "unfinished"));
            }
            run(destination.sink(), ID, PARTS);
            assertRows(destination, "refusals", PARTS);
        }
    }

    @Test
    void twoRunsAtTheSameTimeMakeOneExport() throws Exception {
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int round = 0; round < 25; round++) {
                Destination destination = destination(new Interruptions());
                CyclicBarrier start = new CyclicBarrier(2);
                Callable<Void> run = () -> {
                    DataSink<Row> sink = destination.sink();
                    start.await();
                    try {
                        run(sink, ID, PARTS);
                    } catch (Exception e) {
                        // Either may lose a race: the export then runs again.
                    }
                    return null;
                };
                threads.invokeAll(List.of(run, run)).forEach(done -> done.resultNow());
                run(destination.sink(), ID, PARTS);
                assertRows(destination, "round " + round, PARTS);
            }
        }
    }

    @Test
    void anotherExportToTheSameDestinationIsAddedOrRefused() throws Exception {
        Destination destination = destination(new Interruptions());
        // The other export is under way while the first one runs from end to end.
        destination.sink().prepare("export-2", OTHER.size());
        destination.sink().write("export-2", 0, OTHER.getFirst().iterator(), task());
        run(destination.sink(), ID, PARTS);

        List<List<Row>> expected = new ArrayList<>(PARTS);
        try {
            run(destination.sink(), "export-2", OTHER);
            expected.addAll(OTHER);
        } catch (Exception refused) {
            // A destination that shows one export, such as a directory.
        }
        assertRows(destination, "the other export after the first", expected);
        run(destination.sink(), ID, PARTS);
        assertRows(destination, "the first export run again", expected);
    }

    @Test
    void anExportReplacedByALaterOneNeverComesBack() throws Exception {
        Assumptions.assumeTrue(destination(new Interruptions()).replacing() != null, "no replacing mode");
        for (int effect = 1; ; effect++) {
            Interruptions interruptions = new Interruptions();
            Destination destination = destination(interruptions);
            run(destination.replacing(), ID, PARTS);
            interruptions.stopAfter(effect);
            boolean stopped = stopped(() -> run(destination.replacing(), "export-2", OTHER));
            interruptions.none();
            run(destination.replacing(), ID, PARTS);
            assertNoRowTwice(destination, "stopped after effect " + effect);
            run(destination.replacing(), "export-2", OTHER);
            assertRows(destination, "replaced, stopped after effect " + effect, OTHER);
            run(destination.replacing(), ID, PARTS);
            assertRows(destination, "the replaced export run again", OTHER);
            if (!stopped) {
                return;
            }
        }
    }

    @Test
    void aReplacedExportIsShownUntilTheOtherOneIsWritten() throws Exception {
        Assumptions.assumeTrue(destination(new Interruptions()).replacing() != null, "no replacing mode");
        boolean stopped = true;
        for (int effect = 1; stopped; effect++) {
            Interruptions interruptions = new Interruptions();
            Destination destination = destination(interruptions);
            run(destination.sink(), ID, PARTS);
            interruptions.stopAfter(effect);
            stopped = stopped(() -> write(destination.replacing(), "export-2", OTHER));
            interruptions.none();
            assertRows(destination, "stopped after effect " + effect + ", before the commit", PARTS);
        }
        stopped = true;
        for (int effect = 1; stopped; effect++) {
            String when = "commit stopped after effect " + effect;
            Interruptions interruptions = new Interruptions();
            Destination destination = destination(interruptions);
            run(destination.sink(), ID, PARTS);
            write(destination.replacing(), "export-2", OTHER);
            interruptions.stopAfter(effect);
            stopped = stopped(() -> destination.replacing().commit("export-2", OTHER.size()));
            interruptions.none();
            List<Row> rows = destination.rows();
            assertTrue(holds(PARTS, rows) || holds(OTHER, rows), when + ", rows of both: " + rows);
            run(destination.replacing(), "export-2", OTHER);
            assertRows(destination, when, OTHER);
        }
    }

    private static boolean holds(List<List<Row>> parts, List<Row> rows) {
        return parts.stream().flatMap(Collection::stream).toList().containsAll(rows);
    }

    /** The calls of one run of an export. */
    private void run(DataSink<Row> sink, String id, List<List<Row>> parts) throws Exception {
        write(sink, id, parts);
        sink.commit(id, parts.size());
    }

    /** The calls of one run of an export, but its commit. */
    private void write(DataSink<Row> sink, String id, List<List<Row>> parts) throws Exception {
        sink.prepare(id, parts.size());
        for (int p = 0; p < parts.size(); p++) {
            sink.write(id, p, parts.get(p).iterator(), task());
        }
    }

    private static boolean stopped(Run run) throws Exception {
        try {
            run.run();
            return false;
        } catch (Interruptions.Stopped e) {
            return true;
        }
    }

    private interface Run {
        void run() throws Exception;
    }

    private static void assertRows(Destination destination, String when, List<List<Row>> parts) throws Exception {
        assertEquals(sorted(parts.stream().flatMap(Collection::stream)), sorted(destination.rows().stream()), when);
    }

    private static void assertNoRowTwice(Destination destination, String when) throws Exception {
        List<Row> rows = destination.rows();
        assertEquals(rows.size(), rows.stream().distinct().count(), when + ": " + rows);
    }

    private static List<Row> sorted(Stream<Row> rows) {
        return rows.sorted(Comparator.comparing(row -> (Long) row.get("id"))).toList();
    }

    private static List<Row> rows(long from, int count, String city) {
        List<Row> rows = new ArrayList<>();
        for (long id = from; id < from + count; id++) {
            rows.add(Row.of(List.of("id", "city"), id, city));
        }
        return rows;
    }
}
