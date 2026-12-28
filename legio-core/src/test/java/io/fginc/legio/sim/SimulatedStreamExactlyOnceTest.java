package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.raft.RaftProbe;
import io.fginc.legio.raft.RegistryMachine;
import io.fginc.legio.stream.api.KeyedProcessFunction;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.StreamSource;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * Exactly-once on simulated nodes: a deterministic source, a keyed operator with state, and a
 * transactional sink whose transactions live outside the cluster. Whatever dies (a member running
 * subtasks, the job's coordinator during a checkpoint), every element is committed exactly once
 * and the keyed state counts each element once.
 */
class SimulatedStreamExactlyOnceTest {

    private static final int SPLITS = 4;
    private static final int PER_SPLIT = 500;
    private static final int KEYS = 7;
    /** Elements per split of a stream that must outlast a member's departure and return. */
    private static final int LONG_SPLIT = 3000;

    /** The transactions of each seed's sink: an external system, which no crash in the cluster reaches. */
    private static final Map<Long, Ledger> LEDGERS = new ConcurrentHashMap<>();

    private static final UnaryOperator<Simulation.Builder> CHECKPOINTS = b -> b.streamWorkers()
            .nodes(c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(300))
                    .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5)));

    /** The external commit succeeds, but its caller fails before acknowledging it. */
    @Test
    void aFreshWriterReplaysTheExactCommittedTransactionAfterALostReply() {
        Seeds.runOne(1, CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            Ledger ledger = new Ledger();
            LEDGERS.put(sim.seed(), ledger);
            try {
                List<String> lost = new ArrayList<>();
                List<StreamSink.Writer<Counted>> writers = new ArrayList<>();
                ledger.onCommit = (writer, tx) -> {
                    if (lost.isEmpty()) {
                        lost.add(tx);
                        writers.add(writer);
                        throw new IllegalStateException("commit reply lost");
                    }
                    if (tx.equals(lost.getFirst()) && writer != writers.getFirst()) writers.add(writer);
                };
                StreamJob job = start(a, sim.seed());
                sim.await("replayed commit on another writer", () -> writers.size() > 1, Duration.ofMinutes(2));
                sim.await("everything committed", () -> ledger.committed() >= total(), Duration.ofMinutes(5));
                sim.runFor(Duration.ofSeconds(2));
                ledger.assertExactlyOnce();
                job.cancel();
            } finally {
                LEDGERS.remove(sim.seed());
            }
        });
    }

    /** A member running subtasks dies mid-stream: the job restarts from its last checkpoint. */
    @Test
    void aMemberDyingMidStreamLosesAndRepeatsNothing() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            Ledger ledger = new Ledger();
            LEDGERS.put(sim.seed(), ledger);
            try {
                StreamJob job = start(a, sim.seed());
                sim.await("a quarter committed", () -> ledger.committed() >= total() / 4, Duration.ofMinutes(2));
                sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 700)));
                (Math.floorMod(sim.seed(), 2) == 0 ? b : c).crash();
                assertTrue(ledger.committed() < total(), "the stream was over before the crash");
                sim.await("everything committed", () -> ledger.committed() >= total(), Duration.ofMinutes(5));
                sim.runFor(Duration.ofSeconds(2));
                ledger.assertExactlyOnce();
                job.cancel();
            } finally {
                LEDGERS.remove(sim.seed());
            }
        });
    }

    /** The job's coordinator dies during a checkpoint: another member goes on, nothing is lost or repeated. */
    @Test
    void theCoordinatorDyingDuringACheckpointLosesAndRepeatsNothing() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            Ledger ledger = new Ledger();
            LEDGERS.put(sim.seed(), ledger);
            try {
                StreamJob started = start(a, sim.seed());
                StreamJob job = b.streams().job(started.id());
                sim.await("a checkpoint", () -> ledger.transactions() > 0, Duration.ofMinutes(2));
                // within the next checkpoint, at a point that depends on the seed
                sim.runFor(Duration.ofMillis(Math.floorMod(sim.seed() * 7919, 300)));
                a.crash();
                assertTrue(ledger.committed() < total(), "the stream was over before the crash");
                sim.await("everything committed", () -> ledger.committed() >= total(), Duration.ofMinutes(5));
                sim.runFor(Duration.ofSeconds(2));
                ledger.assertExactlyOnce();
                job.cancel();
            } finally {
                LEDGERS.remove(sim.seed());
            }
        });
    }

    /**
     * A member freezes, cut off from the others, right after its sink prepared a transaction: the job
     * restarts on the others and the stop sent to it is lost. When it comes back, its subtasks, left
     * behind, hear of the checkpoints the new generation completes: what they prepared is never
     * committed, and nothing is lost or repeated.
     */
    @Test
    void subtasksLeftBehindByARestartCommitNothing() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            Ledger ledger = new Ledger(LONG_SPLIT);
            LEDGERS.put(sim.seed(), ledger);
            try {
                StreamJob job = start(a, sim.seed(), LONG_SPLIT);
                sim.await("a checkpoint", () -> ledger.transactions() > 0, Duration.ofMinutes(2));
                String cut = c.member().uuid();
                List<String> leftBehind = new ArrayList<>();
                ledger.onStage = (member, tx) -> {
                    if (member.equals(cut) && leftBehind.isEmpty()) {
                        leftBehind.add(tx);
                        sim.network().isolate(c.host());
                        c.pause();
                    }
                };
                sim.await("a transaction prepared on c", () -> !leftBehind.isEmpty(), Duration.ofMinutes(2));
                ledger.onStage = null;
                sim.awaitStreamWorkers(2, a, b);
                int transactions = ledger.transactions();
                sim.await(
                        "checkpoints of the restarted job",
                        () -> ledger.transactions() > transactions + 2,
                        Duration.ofMinutes(2));
                assertTrue(ledger.committed() < ledger.total(), "the stream was over before c came back");
                sim.network().heal();
                c.resume();
                sim.await("everything committed", () -> ledger.committed() >= ledger.total(), Duration.ofMinutes(5));
                sim.runFor(Duration.ofSeconds(5));
                assertFalse(ledger.isCommitted(leftBehind.getFirst()), "committed by a subtask left behind");
                ledger.assertExactlyOnce();
                job.cancel();
            } finally {
                LEDGERS.remove(sim.seed());
            }
        });
    }

    /** The coordinator disappears after preparing, before acknowledging. Only D can recover. */
    @Test
    void storageOnlyMembersNeverBlockABarrierAndAFormerCoordinatorCannotCommit() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .nodes(c -> c.partitionCount(7)
                                .operationTimeout(Duration.ofSeconds(4))
                                .cpVoters("A", "B", "D")
                                .option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(300))
                                .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5)))
                        .node("node-1", c -> c.nodeId("A"))
                        .node("node-2", c -> c.nodeId("B"))
                        .node("node-3", c -> c.nodeId("C").liteMember(true).service(Streams.SERVICE))
                        .node("node-4", c -> c.nodeId("D").liteMember(true).service(Streams.SERVICE)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    var c = sim.start();
                    var d = sim.start();
                    var timeout = Duration.ofMinutes(2);
                    sim.awaitMembers(4, a, b, c, d);
                    sim.await(
                            "stream workers",
                            () -> java.util.stream.Stream.of(c, d)
                                    .allMatch(n -> n.node()
                                                    .services()
                                                    .targets(Streams.SERVICE)
                                                    .size()
                                            == 2),
                            timeout);
                    sim.await(
                            "registry leader",
                            () -> java.util.stream.Stream.of(a, b, d)
                                    .anyMatch(n -> RaftProbe.leading(
                                            n.raftGroups().group("legio.engines", RegistryMachine::new))),
                            timeout);
                    assertThrows(LegioException.class, () -> a.streams());
                    assertThrows(LegioException.class, () -> b.streams());
                    assertThrows(LegioException.class, () -> c.datasets());
                    assertThrows(LegioException.class, d::executor);
                    var ledger = new Ledger(LONG_SPLIT);
                    LEDGERS.put(sim.seed(), ledger);
                    try {
                        var job = start(c, sim.seed(), LONG_SPLIT);
                        sim.await("first checkpoint", () -> ledger.transactions() > 0, timeout);
                        List<String> stale = new ArrayList<>();
                        ledger.onStage = (member, tx) -> {
                            if (member.equals("C") && stale.isEmpty()) {
                                stale.add(tx);
                                sim.network().isolate(c.host());
                                c.pause();
                            }
                        };
                        sim.await("preparation before acknowledgement", () -> !stale.isEmpty(), timeout);
                        ledger.onStage = null;
                        sim.awaitMembers(3, a, b, d);
                        int committed = ledger.transactions();
                        sim.await(
                                "new checkpoints without the former owner",
                                () -> ledger.transactions() > committed + 2,
                                timeout);
                        var resumed = MemberContext.of(d.memberApi())
                                .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                .job(job.id());
                        assertEquals("D", resumed.coordinator());
                        assertTrue(resumed.generation() > 1);
                        assertEquals(
                                resumed.subtasks(), d.streams().localStats().subtasks());
                        sim.network().heal();
                        c.resume();
                        sim.awaitMembers(4, a, b, c, d);
                        sim.await("remaining output", () -> ledger.committed() >= ledger.total(), timeout);
                        sim.runFor(Duration.ofSeconds(2));
                        assertFalse(ledger.isCommitted(stale.getFirst()));
                        ledger.assertExactlyOnce();
                        assertEquals(
                                "D",
                                MemberContext.of(c.memberApi())
                                        .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                        .job(job.id())
                                        .coordinator());
                        job.cancel();
                        assertEquals(
                                StreamJob.Status.CANCELLED,
                                d.streams().job(job.id()).status());
                    } finally {
                        LEDGERS.remove(sim.seed());
                    }
                });
    }

    private static int total() {
        return SPLITS * PER_SPLIT;
    }

    private static StreamJob start(SimNode node, long seed) {
        return start(node, seed, PER_SPLIT);
    }

    private static StreamJob start(SimNode node, long seed, int perSplit) {
        return node.streams()
                .from(new CountingSource(SPLITS, perSplit), WatermarkStrategy.<Long>none())
                .map(x -> x)
                .keyBy(x -> (int) (x % KEYS))
                .process(new CountPerKey())
                .to(new LedgerSink(seed))
                .start("exactly-once-" + seed, 3);
    }

    /** An element and how many elements of its key came before it, plus one: kept in keyed state. */
    record Counted(long value, int key, long count) implements Serializable {}

    /** Counts the elements of each key in keyed state. */
    static final class CountPerKey implements KeyedProcessFunction<Integer, Long, Counted> {
        private static final long serialVersionUID = 1L;

        @Override
        public void process(Integer key, Long element, Context<Integer, Counted> context) {
            KeyedProcessFunction.ValueState<Long> count = context.state("count");
            long next = count.value() == null ? 1 : count.value() + 1;
            count.update(next);
            context.emit(new Counted(element, key, next));
        }
    }

    // --- a deterministic source ---------------------------------------------------------------

    record CountSplit(int index) implements StreamSource.Split {
        @Override
        public String id() {
            return "split-" + index;
        }
    }

    /** {@code splits} splits, split {@code s} emitting {@code s * 1_000_000 + k} for k below {@code perSplit}. */
    record CountingSource(int splits, int perSplit) implements StreamSource<Long, CountSplit> {

        @Override
        public List<CountSplit> splits(TaskContext task) {
            return IntStream.range(0, splits).mapToObj(CountSplit::new).toList();
        }

        @Override
        public Reader<Long> open(CountSplit split, byte[] position, TaskContext task) {
            long start = position == null ? 0 : ByteBuffer.wrap(position).getLong();
            return new Reader<>() {
                long next = start;
                /** Every other poll emits nothing, so that the runtime waits: about 250 elements a second. */
                boolean pause;

                @Override
                public boolean poll(Duration maxWait, Emitter<Long> out) {
                    pause = !pause;
                    for (int i = 0; i < 5 && next < perSplit && !pause; i++) {
                        out.emit(split.index() * 1_000_000L + next);
                        next++;
                    }
                    return true;
                }

                @Override
                public byte[] position() {
                    return ByteBuffer.allocate(Long.BYTES).putLong(next).array();
                }
            };
        }
    }

    // --- a transactional sink -----------------------------------------------------------------

    /** Transactions of a sink: staged by prepare, made visible by commit, once per transaction. */
    static final class Ledger {
        private final int perSplit;
        private final Map<String, List<Counted>> staged = new HashMap<>();
        private final Map<String, List<Counted>> committed = new HashMap<>();
        private int committedCount;
        /** Told of each transaction staged, with the uuid of the member that staged it. */
        volatile BiConsumer<String, String> onStage;

        volatile BiConsumer<StreamSink.Writer<Counted>, String> onCommit;

        Ledger() {
            this(PER_SPLIT);
        }

        Ledger(int perSplit) {
            this.perSplit = perSplit;
        }

        int total() {
            return SPLITS * perSplit;
        }

        void stage(String member, String tx, List<Counted> elements) {
            synchronized (this) {
                staged.put(tx, List.copyOf(elements));
            }
            BiConsumer<String, String> hook = onStage;
            if (hook != null) {
                hook.accept(member, tx);
            }
        }

        synchronized boolean isCommitted(String tx) {
            return committed.containsKey(tx);
        }

        synchronized void commit(String tx) {
            if (committed.containsKey(tx)) {
                return;
            }
            List<Counted> elements = staged.remove(tx);
            if (elements != null) {
                committed.put(tx, elements);
                committedCount += elements.size();
            }
        }

        synchronized void abort(String tx) {
            staged.remove(tx);
        }

        synchronized int committed() {
            return committedCount;
        }

        synchronized int transactions() {
            return committed.size();
        }

        synchronized void assertExactlyOnce() {
            Map<Long, Integer> seen = new HashMap<>();
            Map<Integer, TreeSet<Long>> counts = new HashMap<>();
            Map<Integer, Integer> perKey = new HashMap<>();
            for (List<Counted> tx : committed.values()) {
                for (Counted e : tx) {
                    seen.merge(e.value(), 1, Integer::sum);
                    counts.computeIfAbsent(e.key(), k -> new TreeSet<>()).add(e.count());
                    perKey.merge(e.key(), 1, Integer::sum);
                }
            }
            List<Long> repeated = new ArrayList<>();
            seen.forEach((v, n) -> {
                if (n > 1) repeated.add(v);
            });
            assertTrue(repeated.isEmpty(), "committed more than once: " + repeated);
            assertEquals(total(), seen.size(), "committed elements");
            for (int s = 0; s < SPLITS; s++) {
                for (int k = 0; k < perSplit; k++) {
                    assertTrue(seen.containsKey(s * 1_000_000L + k), "lost " + (s * 1_000_000L + k));
                }
            }
            perKey.forEach((key, n) -> {
                TreeSet<Long> c = counts.get(key);
                assertEquals(n, c.size(), "key " + key + ": a count repeated, so the state counted twice");
                assertEquals(
                        n.longValue(), c.last(), "key " + key + ": the state counted an element twice or lost one");
            });
        }
    }

    /** Writes into the seed's {@link Ledger}: a transaction per subtask and checkpoint. */
    record LedgerSink(long seed) implements StreamSink<Counted> {

        @Override
        public Writer<Counted> open(int subtask, int parallelism, TaskContext task) {
            Ledger ledger = LEDGERS.get(seed);
            return new Writer<>() {
                final List<Counted> buffer = new ArrayList<>();

                @Override
                public void write(Counted element) {
                    buffer.add(element);
                }

                @Override
                public byte[] prepare(long checkpoint) {
                    if (buffer.isEmpty()) {
                        return new byte[0];
                    }
                    String tx = subtask + "@" + checkpoint;
                    ledger.stage(task.member().uuid(), tx, buffer);
                    buffer.clear();
                    return tx.getBytes(StandardCharsets.UTF_8);
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {
                    if (prepared.length > 0) {
                        String tx = new String(prepared, StandardCharsets.UTF_8);
                        ledger.commit(tx);
                        if (ledger.onCommit != null) ledger.onCommit.accept(this, tx);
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
