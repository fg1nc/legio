package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TaskContext;
import io.fginc.legio.stream.api.KeyedProcessFunction;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.StreamSource;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Exactly-once at the end of bounded streams, on simulated nodes. A subtask whose splits or inputs
 * all ended commits what its sinks wrote last through the next checkpoint, not on its own: a member
 * dying before that checkpoint makes the job read the end again from the last complete checkpoint,
 * and nothing is committed twice. A job is finished only once everything it wrote is committed.
 *
 * <p>The sinks give each transaction a fresh id, as {@code FileStreamSink} does with its file
 * names: a transaction prepared again after a restart is a new one, and commits its elements again.
 */
class SimulatedStreamEndExactlyOnceTest {

    private static final int SHORT = 400;
    private static final int LONG = 4000;
    private static final int KEYS = 5;
    private static final Map<Long, Ledger> LEDGERS = new ConcurrentHashMap<>();

    private static final UnaryOperator<Simulation.Builder> CHECKPOINTS = b -> b.streamWorkers()
            .nodes(c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(1500))
                    .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5)));

    /**
     * The short split ends and its last elements are committed; then the member of the long split's
     * subtask dies and the job restarts from its last checkpoint: the short split's end is not
     * committed again.
     */
    @Test
    void aSubtaskThatEndedThenRestartsCommitsNothingTwice() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            Ledger ledger = new Ledger();
            LEDGERS.put(sim.seed(), ledger);
            try {
                StreamJob started = a.streams()
                        .from(new Source(List.of(SHORT, LONG)), WatermarkStrategy.<Long>none())
                        .map(x -> x)
                        .to(new LedgerSink(sim.seed(), "chain"))
                        .start("end-restart-" + sim.seed(), 2);
                sim.await(
                        "the short split committed whole",
                        () -> ledger.committedOfSplit(0) >= SHORT,
                        Duration.ofMinutes(2));
                String victim = ledger.members.get("chain/1");
                SimNode dies = null;
                for (SimNode n : List.of(a, b, c)) {
                    if (n.member().uuid().equals(victim)) {
                        dies = n;
                    }
                }
                assertNotNull(dies, "the member of the long split's subtask");
                assertTrue(ledger.distinct() < SHORT + LONG, "the stream was over before the crash");
                dies.crash();
                SimNode survivor = dies == a ? b : a;
                StreamJob job = survivor.streams().job(started.id());
                sim.await("the job finished", () -> job.status() == StreamJob.Status.FINISHED, Duration.ofMinutes(5));
                ledger.assertExactlyOnce(List.of(SHORT, LONG), "chain");
            } finally {
                LEDGERS.remove(sim.seed());
            }
        });
    }

    /**
     * Bounded splits of different lengths, a sink in the source's chain and one after a keyed
     * operator, no failure: the job always finishes, and by then every element is committed once.
     */
    @Test
    void aBoundedStreamFinishesWithEachElementCommittedOnce() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            Ledger ledger = new Ledger();
            LEDGERS.put(sim.seed(), ledger);
            List<Integer> sizes = List.of(150, 600, 1200);
            try {
                StreamJob job = a.streams()
                        .from(new Source(sizes), WatermarkStrategy.<Long>none())
                        .to(new LedgerSink(sim.seed(), "chain"))
                        .keyBy(x -> (int) (x % KEYS))
                        .process(new Forward())
                        .to(new LedgerSink(sim.seed(), "keyed"))
                        .start("end-bounded-" + sim.seed(), 3);
                sim.await("the job finished", () -> job.status() == StreamJob.Status.FINISHED, Duration.ofMinutes(5));
                // A job is finished only once everything it wrote is committed.
                ledger.assertExactlyOnce(sizes, "chain");
                ledger.assertExactlyOnce(sizes, "keyed");
                long transactions = ledger.transactions();
                sim.runFor(Duration.ofSeconds(5));
                assertEquals(transactions, ledger.transactions(), "transactions committed after the end");
            } finally {
                LEDGERS.remove(sim.seed());
            }
        });
    }

    /** Gives each element on, through a keyed operator. */
    static final class Forward implements KeyedProcessFunction<Integer, Long, Long> {
        private static final long serialVersionUID = 1L;

        @Override
        public void process(Integer key, Long element, Context<Integer, Long> context) {
            context.emit(element);
        }
    }

    record PSplit(int index) implements StreamSource.Split {
        @Override
        public String id() {
            return "split-" + index;
        }
    }

    /** Split {@code s} emits {@code s * 1_000_000 + k} for k below {@code sizes[s]}, then ends. */
    record Source(List<Integer> sizes) implements StreamSource<Long, PSplit> {
        @Override
        public List<PSplit> splits(TaskContext task) {
            return IntStream.range(0, sizes.size()).mapToObj(PSplit::new).toList();
        }

        @Override
        public Reader<Long> open(PSplit split, byte[] position, TaskContext task) {
            long start = position == null ? 0 : ByteBuffer.wrap(position).getLong();
            int size = sizes.get(split.index());
            return new Reader<>() {
                long next = start;
                /** Every other poll emits nothing, so that the runtime waits. */
                boolean pause;

                @Override
                public boolean poll(Duration maxWait, Emitter<Long> out) {
                    pause = !pause;
                    for (int i = 0; i < 5 && next < size && !pause; i++) {
                        out.emit(split.index() * 1_000_000L + next);
                        next++;
                    }
                    return next < size;
                }

                @Override
                public byte[] position() {
                    return ByteBuffer.allocate(Long.BYTES).putLong(next).array();
                }
            };
        }
    }

    /** Transactions of the sinks, outside the cluster: staged by prepare, visible once committed. */
    static final class Ledger {
        private final Map<String, List<Long>> staged = new HashMap<>();
        private final Map<String, List<Long>> committed = new HashMap<>();
        /** Sink name / subtask → uuid of the member that opened its writer last. */
        final Map<String, String> members = new ConcurrentHashMap<>();

        final AtomicLong ids = new AtomicLong();

        synchronized void stage(String tx, List<Long> elements) {
            staged.put(tx, List.copyOf(elements));
        }

        synchronized void commit(String tx) {
            List<Long> elements = staged.remove(tx);
            if (elements != null && !committed.containsKey(tx)) {
                committed.put(tx, elements);
            }
        }

        synchronized void abort(String tx) {
            staged.remove(tx);
        }

        synchronized long transactions() {
            return committed.size();
        }

        synchronized long committedOfSplit(int split) {
            return committed.entrySet().stream()
                    .filter(e -> e.getKey().startsWith("chain/"))
                    .flatMap(e -> e.getValue().stream())
                    .filter(v -> v / 1_000_000L == split)
                    .distinct()
                    .count();
        }

        synchronized long distinct() {
            return seen("chain").size();
        }

        private Map<Long, Integer> seen(String sink) {
            Map<Long, Integer> seen = new HashMap<>();
            committed.forEach((tx, elements) -> {
                if (tx.startsWith(sink + "/")) {
                    elements.forEach(e -> seen.merge(e, 1, Integer::sum));
                }
            });
            return seen;
        }

        synchronized void assertExactlyOnce(List<Integer> sizes, String sink) {
            Map<Long, Integer> seen = seen(sink);
            List<Long> repeated = new ArrayList<>();
            seen.forEach((v, n) -> {
                if (n > 1) {
                    repeated.add(v);
                }
            });
            repeated.sort(null);
            assertTrue(
                    repeated.isEmpty(),
                    sink + ": " + repeated.size() + " elements committed more than once, e.g. "
                            + repeated.subList(0, Math.min(5, repeated.size())));
            int total = 0;
            for (int s = 0; s < sizes.size(); s++) {
                total += sizes.get(s);
                for (int k = 0; k < sizes.get(s); k++) {
                    assertTrue(seen.containsKey(s * 1_000_000L + k), sink + ": lost " + (s * 1_000_000L + k));
                }
            }
            assertEquals(total, seen.size(), sink + ": elements committed");
        }
    }

    /** Writes into the seed's {@link Ledger}, a transaction of a fresh id per prepare. */
    record LedgerSink(long seed, String name) implements StreamSink<Long> {
        @Override
        public Writer<Long> open(int subtask, int parallelism, TaskContext task) {
            Ledger ledger = LEDGERS.get(seed);
            ledger.members.put(name + "/" + subtask, task.member().uuid());
            return new Writer<>() {
                final List<Long> buffer = new ArrayList<>();

                @Override
                public void write(Long element) {
                    buffer.add(element);
                }

                @Override
                public byte[] prepare(long checkpoint) {
                    if (buffer.isEmpty()) {
                        return new byte[0];
                    }
                    String tx = name + "/" + subtask + "@" + checkpoint + "#" + ledger.ids.incrementAndGet();
                    ledger.stage(tx, buffer);
                    buffer.clear();
                    return tx.getBytes(StandardCharsets.UTF_8);
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {
                    if (prepared.length > 0) {
                        ledger.commit(new String(prepared, StandardCharsets.UTF_8));
                    }
                }

                @Override
                public void abort(long checkpoint, byte[] prepared) {
                    if (prepared.length > 0) {
                        ledger.abort(new String(prepared, StandardCharsets.UTF_8));
                    }
                }
            };
        }
    }
}
