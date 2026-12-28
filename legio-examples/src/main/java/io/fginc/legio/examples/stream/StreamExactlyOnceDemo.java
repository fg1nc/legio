package io.fginc.legio.examples.stream;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TaskContext;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.StreamSource;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/**
 * Exactly once in spite of a crash: a stream takes a checkpoint every half second (aligned barriers
 * from its sources, snapshots of its readers' positions, of its keyed state and of what its sink
 * prepared), and its sink makes its writes visible only once the checkpoint they belong to is
 * complete. When a member dies, the job starts again from its last complete checkpoint: the
 * elements read since are read again, and what the sink had prepared for them is never committed.
 *
 * <p>Three nodes, the third in a JVM of its own, killed with {@code kill -9} mid-stream. The sink
 * writes in transactions kept in two maps: {@code prepare} stages a transaction, {@code commit} moves
 * it to the committed ones, once. A running count per key, kept in keyed state, numbers the elements.
 *
 * <p>What you should see: checkpoints completing; node 3 killed; the job restarting and finishing;
 * every element committed exactly once, and each key's counts 1, 2, 3... without a gap or a repeat.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=stream-exactly-once}.
 */
public final class StreamExactlyOnceDemo {

    private static final int SPLITS = 4;
    private static final int PER_SPLIT = 1_500;
    private static final int KEYS = 10;
    private static final Duration INTERVAL = Duration.ofMillis(500);

    private StreamExactlyOnceDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("stream-exactly-once");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0, c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, INTERVAL));
            LegioNode node2 = cluster.start(1, c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, INTERVAL));
            ChildNode node3 = cluster.startInChildJvm(
                    2, Map.of("LEGIO_STREAM_CHECKPOINT_INTERVAL_MS", Long.toString(INTERVAL.toMillis())));
            cluster.awaitMembers(3, node1, node2);

            out.step("a stream: " + SPLITS + " splits of " + PER_SPLIT
                    + " numbers, a count per key, a transactional sink");
            StreamJob job = Streams.on(node1)
                    .from(new Numbers(SPLITS, PER_SPLIT), WatermarkStrategy.<Long>none())
                    .keyBy(n -> (int) (n % KEYS))
                    .process(
                            (Integer key,
                                    Long n,
                                    io.fginc.legio.stream.api.KeyedProcessFunction.Context<Integer, String> ctx) -> {
                                io.fginc.legio.stream.api.KeyedProcessFunction.ValueState<Long> count =
                                        ctx.state("count");
                                long next = count.value() == null ? 1 : count.value() + 1;
                                count.update(next);
                                ctx.emit(key + ":" + next + ":" + n);
                            })
                    .to(new LedgerSink("ledger"))
                    .start("exactly-once");
            Expect.that(job.awaitCheckpoint(2, Await.TIMEOUT), "two checkpoints complete");
            LegioMap<String, List<String>> committed = node1.memberMap("ledger.committed");
            out.printf(
                    "checkpoint 2 complete: %d elements committed in %d transactions",
                    count(committed), committed.size());

            out.step("kill -9 node 3 mid-stream");
            node3.kill();
            long killed = System.nanoTime();
            Await.until("every element committed", () -> count(committed) >= SPLITS * PER_SPLIT);
            out.printf(
                    "every element committed %d ms after the kill, in %d transactions; job %s",
                    (System.nanoTime() - killed) / 1_000_000, committed.size(), job.status());

            out.step("check: each element once, each key counted 1, 2, 3... without a gap or a repeat");
            Map<Long, Integer> seen = new HashMap<>();
            Map<Integer, List<Long>> counts = new HashMap<>();
            for (List<String> tx : new ArrayList<>(committed.values())) {
                for (String e : tx) {
                    String[] parts = e.split(":");
                    seen.merge(Long.parseLong(parts[2]), 1, Integer::sum);
                    counts.computeIfAbsent(Integer.parseInt(parts[0]), k -> new ArrayList<>())
                            .add(Long.parseLong(parts[1]));
                }
            }
            long repeated = seen.values().stream().filter(n -> n > 1).count();
            out.printf("%d distinct elements, %d repeated", seen.size(), repeated);
            Expect.that(seen.size() == SPLITS * PER_SPLIT && repeated == 0, "every element committed exactly once");
            boolean counted = counts.values().stream().allMatch(c -> {
                List<Long> sorted = c.stream().sorted().toList();
                return IntStream.range(0, sorted.size()).allMatch(i -> sorted.get(i) == i + 1);
            });
            Expect.that(counted, "the keyed state counted every element once");
            job.cancel();
        }
    }

    private static long count(LegioMap<String, List<String>> committed) {
        return committed.values().stream().mapToLong(List::size).sum();
    }

    /** A split of {@link Numbers}. */
    record Part(int index) implements StreamSource.Split {
        @Override
        public String id() {
            return "part-" + index;
        }
    }

    /** {@code splits} splits, split {@code s} emitting {@code s * 1_000_000 + k} for k below {@code perSplit}, a few per millisecond. */
    record Numbers(int splits, int perSplit) implements StreamSource<Long, Part> {

        @Override
        public List<Part> splits(TaskContext task) {
            return IntStream.range(0, splits).mapToObj(Part::new).toList();
        }

        @Override
        public Reader<Long> open(Part split, byte[] position, TaskContext task) {
            long start = position == null ? 0 : ByteBuffer.wrap(position).getLong();
            return new Reader<>() {
                long next = start;

                @Override
                public boolean poll(Duration maxWait, Emitter<Long> out) throws InterruptedException {
                    Thread.sleep(Math.min(5, maxWait.toMillis()));
                    for (int i = 0; i < 5 && next < perSplit; i++) {
                        out.emit(split.index() * 1_000_000L + next++);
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

    /**
     * Writes in transactions kept in the maps {@code <name>.staged} and {@code <name>.committed}: one
     * per subtask and checkpoint, staged by {@code prepare}, moved once to the committed ones.
     */
    record LedgerSink(String name) implements StreamSink<String> {

        @Override
        public Writer<String> open(int subtask, int parallelism, TaskContext task) {
            LegioMap<String, List<String>> staged = task.legio().memberMap(name + ".staged");
            LegioMap<String, List<String>> committed = task.legio().memberMap(name + ".committed");
            return new Writer<>() {
                final List<String> buffer = new ArrayList<>();

                @Override
                public void write(String element) {
                    buffer.add(element);
                }

                @Override
                public byte[] prepare(long checkpoint) {
                    if (buffer.isEmpty()) {
                        return new byte[0];
                    }
                    String tx = subtask + "@" + checkpoint;
                    staged.put(tx, List.copyOf(buffer));
                    buffer.clear();
                    return tx.getBytes(StandardCharsets.UTF_8);
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {
                    if (prepared.length == 0) {
                        return;
                    }
                    String tx = new String(prepared, StandardCharsets.UTF_8);
                    List<String> elements = staged.get(tx);
                    if (elements != null) {
                        committed.putIfAbsent(tx, elements);
                        staged.remove(tx);
                    }
                }

                @Override
                public void abort(long checkpoint, byte[] prepared) {
                    if (prepared.length > 0) {
                        staged.remove(new String(prepared, StandardCharsets.UTF_8));
                    }
                }
            };
        }
    }
}
