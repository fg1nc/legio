package io.fginc.legio.stream.api;

import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One subtask of a stream, on the Java side: the operator's steps chained, its source readers
 * (operator 0) or its keyed windows or state (later operators), and the writers of its sinks.
 *
 * <p><b>Snapshot.</b> Positions of the readers, what each sink prepared and has not committed
 * yet, and the keyed state. Restored, the sinks first commit what the snapshot prepared (commit is
 * idempotent), then the readers open at their positions.
 */
final class StreamSubtask implements StreamRuntime.Logic {

    private static final System.Logger LOG = System.getLogger(StreamSubtask.class.getName());

    /** Version of the snapshots, which starts each of them. */
    static final int VERSION = 3;

    private final JavaStreamRuntime runtime;
    private final SubtaskId id;
    private final StreamPlan plan;
    private final List<SinkHandle> sinks = new ArrayList<>();
    private final AtomicLong late = new AtomicLong();

    private final List<SplitReader> readers = new ArrayList<>();
    private WindowOperator window;
    private ProcessOperator process;
    private final Collector chain;

    /** Where the current call sends its elements. */
    private StreamRuntime.Output out;

    /** Positions kept by checkpoints not complete yet: checkpoint → split id → position. */
    private final TreeMap<Long, Map<String, byte[]>> positions = new TreeMap<>();

    private long sourceWatermark = Long.MIN_VALUE;

    StreamSubtask(
            JavaStreamRuntime runtime,
            SubtaskId id,
            StreamPlan plan,
            int[] parallelism,
            List<byte[]> splits,
            long checkpoint,
            InputStream state)
            throws Exception {
        this.runtime = runtime;
        this.id = id;
        this.plan = plan;
        List<List<StreamPlan.Step>> operators = plan.operators();
        int op = id.operator();
        List<StreamPlan.Step> steps = operators.get(op);
        StreamPlan.KeyBy nextKey = op + 1 < operators.size()
                ? (StreamPlan.KeyBy) operators.get(op + 1).get(0)
                : null;

        Collector next = tail(nextKey);
        int first = op == 0 ? 0 : 2;
        // Sinks are numbered in the order of the steps, the late-element sink of a window last.
        List<StreamPlan.Step> narrow = steps.subList(Math.min(first, steps.size()), steps.size());
        List<SinkHandle> chained = new ArrayList<>();
        for (int i = narrow.size() - 1; i >= 0; i--) {
            next = wrap(narrow.get(i), next, chained, parallelism[op]);
        }
        for (int i = chained.size() - 1; i >= 0; i--) {
            sinks.add(chained.get(i));
        }
        if (op > 0) {
            boolean eventTime = plan.watermarks().isEventTime();
            switch (steps.get(1)) {
                case StreamPlan.WindowStep w -> {
                    SinkHandle lateSink = null;
                    if (w.late() != null) {
                        lateSink = new SinkHandle(w.late());
                        sinks.add(lateSink);
                    }
                    window = new WindowOperator(w, next, lateSink, late, runtime.serializer());
                }
                case StreamPlan.ProcessStep p ->
                    process = new ProcessOperator(p.function(), eventTime, next, runtime.serializer(), runtime.clock());
                default -> throw new IllegalStateException("A keyed operator starts with a window or a process step");
            }
        }
        this.chain = next;

        Restored restored = state == null ? null : Restored.read(state, sinks.size());
        for (SinkHandle sink : sinks) {
            sink.writer = sink.sink.open(id.index(), parallelism[op], runtime);
        }
        if (restored != null) {
            for (int i = 0; i < sinks.size(); i++) {
                for (Map.Entry<Long, byte[]> prepared : restored.prepared.get(i).entrySet()) {
                    if (prepared.getKey() <= checkpoint) {
                        sinks.get(i).writer.commit(prepared.getKey(), prepared.getValue());
                    }
                }
            }
            if (restored.keyed) {
                if (window != null) {
                    window.restore(restored.in);
                }
                if (process != null) {
                    process.restore(restored.in);
                }
            }
            if (restored.in.read() != -1) {
                throw new IOException("More in the snapshot of " + id + " than its state");
            }
        }
        // What the restored checkpoint prepared is committed: anything else prepared before is not kept.
        for (SinkHandle sink : sinks) {
            sink.writer.recover(restored == null ? StreamRuntime.NO_CHECKPOINT : checkpoint);
        }
        if (op == 0) {
            @SuppressWarnings("unchecked")
            StreamSource<Object, StreamSource.Split> source = (StreamSource<Object, StreamSource.Split>) plan.source();
            for (byte[] bytes : splits) {
                StreamSource.Split split =
                        (StreamSource.Split) MemberContext.of(runtime.legio()).decodeTask(bytes);
                SplitState kept = restored == null ? null : restored.splits.get(split.id());
                SplitReader reader = new SplitReader(split.id());
                if (kept != null) {
                    reader.maxTime = kept.maxTime;
                    reader.position = kept.position;
                    reader.ended = kept.ended;
                }
                if (!reader.ended) {
                    reader.reader = plan.seed() == null
                            ? source.open(split, reader.position, runtime)
                            : source.openFromSavepoint(split, reader.position, runtime);
                }
                readers.add(reader);
            }
        }
    }

    // --- the chain ----------------------------------------------------------------------------

    /** Receives the elements of one step. */
    @FunctionalInterface
    interface Collector {
        void collect(Object value, long time) throws Exception;
    }

    /** The end of the chain: to the next operator by the key's hash, or nowhere. */
    private Collector tail(StreamPlan.KeyBy nextKey) {
        if (nextKey == null) {
            return (value, time) -> {};
        }
        return (value, time) -> {
            Object key = nextKey.key().apply(value);
            if (key == null) {
                throw new NullPointerException("A key-by gave a null key for " + value);
            }
            out.emit(runtime.serializer().toBytes(key), runtime.serializer().toBytes(value), time);
        };
    }

    private Collector wrap(StreamPlan.Step step, Collector next, List<SinkHandle> chained, int parallelism) {
        return switch (step) {
            case StreamPlan.MapStep m ->
                (value, time) -> next.collect(m.function().apply(value), time);
            case StreamPlan.FilterStep f ->
                (value, time) -> {
                    if (f.predicate().test(value)) {
                        next.collect(value, time);
                    }
                };
            case StreamPlan.FlatMapStep f ->
                (value, time) -> {
                    Iterable<?> many = f.function().apply(value);
                    if (many != null) {
                        for (Object one : many) {
                            next.collect(one, time);
                        }
                    }
                };
            case StreamPlan.SinkStep s -> {
                SinkHandle sink = new SinkHandle(s.sink());
                chained.add(sink);
                yield (value, time) -> {
                    sink.writer.write(value);
                    next.collect(value, time);
                };
            }
            default -> throw new IllegalStateException("Not a step of a chain: " + step);
        };
    }

    // --- Logic ----------------------------------------------------------------------------------

    @Override
    public boolean poll(Duration maxWait, StreamRuntime.Output out) throws Exception {
        this.out = out;
        WatermarkStrategy<Object> strategy = watermarks();
        long slice = Math.max(1, maxWait.toMillis() / Math.max(1, readers.size()));
        boolean open = false;
        for (SplitReader reader : readers) {
            if (reader.ended) {
                continue;
            }
            Emitter emitter = new Emitter(reader, strategy);
            long started = runtime.clock().millis();
            reader.emitted = false;
            boolean more = reader.reader.poll(Duration.ofMillis(slice), emitter);
            if (reader.emitted) {
                reader.silentSince = -1;
            } else if (reader.silentSince < 0) {
                reader.silentSince = started;
            }
            if (!more) {
                reader.position = reader.reader.position();
                reader.ended = true;
                closeQuietly(reader);
            } else {
                open = true;
            }
        }
        if (strategy.isEventTime()) {
            sourceWatermark(strategy);
        }
        return open;
    }

    /**
     * The smallest watermark of the splits that are neither ended nor idle. A split is idle once its
     * polls have emitted nothing for the idle timeout: time spent emitting, or waiting for credit
     * downstream, does not count, so a split that is only slow is never left out. When every split is
     * idle, the watermark first goes to the highest of theirs, as if they had gone idle one after the
     * other, then the subtask is idle.
     */
    private void sourceWatermark(WatermarkStrategy<Object> strategy) {
        long now = runtime.clock().millis();
        long bound = strategy.maxOutOfOrderness().toMillis();
        Duration idle = strategy.idleTimeout();
        long min = Long.MAX_VALUE;
        long highestIdle = Long.MIN_VALUE;
        boolean active = false;
        boolean open = false;
        for (SplitReader reader : readers) {
            if (reader.ended) {
                continue;
            }
            open = true;
            long wm = reader.maxTime == Long.MIN_VALUE ? Long.MIN_VALUE : reader.maxTime - bound - 1;
            if (idle != null && reader.silentSince >= 0 && now - reader.silentSince >= idle.toMillis()) {
                highestIdle = Math.max(highestIdle, wm);
                continue;
            }
            active = true;
            min = Math.min(min, wm);
        }
        if (!active) {
            if (open) {
                if (highestIdle > sourceWatermark) {
                    sourceWatermark = highestIdle;
                    out.watermark(highestIdle);
                }
                out.idle();
            }
            return;
        }
        if (min > sourceWatermark) {
            sourceWatermark = min;
            out.watermark(min);
        }
    }

    @SuppressWarnings("unchecked")
    private WatermarkStrategy<Object> watermarks() {
        return (WatermarkStrategy<Object>) plan.watermarks();
    }

    /** Gives a reader's elements to the chain with their event time. */
    private final class Emitter implements StreamSource.Emitter<Object> {
        private final SplitReader reader;
        private final WatermarkStrategy<Object> strategy;

        Emitter(SplitReader reader, WatermarkStrategy<Object> strategy) {
            this.reader = reader;
            this.strategy = strategy;
        }

        @Override
        public void emit(Object element) {
            emit(element, strategy.isEventTime() ? runtime.clock().millis() : Long.MIN_VALUE);
        }

        @Override
        public void emit(Object element, long eventTime) {
            long time = strategy.isEventTime() ? strategy.timestamp(element, eventTime) : eventTime;
            reader.emitted = true;
            if (time > reader.maxTime) {
                reader.maxTime = time;
            }
            try {
                chain.collect(element, time);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new LegioException("Stream step failed: " + e, e);
            }
        }
    }

    @Override
    public void process(byte[] key, byte[] value, long time, StreamRuntime.Output out) throws Exception {
        this.out = out;
        Object element = runtime.serializer().fromBytes(value);
        long now = runtime.clock().millis();
        if (window != null) {
            window.element(key, element, time, now);
        } else if (process != null) {
            process.element(key, element, time);
        } else {
            chain.collect(element, time);
        }
    }

    @Override
    public void watermark(long watermark, StreamRuntime.Output out) throws Exception {
        this.out = out;
        if (window != null && !window.processingTime()) {
            window.advance(watermark);
        }
        if (process != null) {
            process.watermark(watermark);
        }
    }

    @Override
    public void time(long now, StreamRuntime.Output out) throws Exception {
        this.out = out;
        if (window != null && window.processingTime()) {
            window.advance(now - 1);
        }
        if (process != null) {
            process.time(now);
        }
    }

    @Override
    public long nextTimer() {
        if (window != null && window.processingTime()) {
            return window.nextDue() == Long.MAX_VALUE ? Long.MAX_VALUE : window.nextDue() + 1;
        }
        if (process != null) {
            return process.nextTimer();
        }
        return Long.MAX_VALUE;
    }

    @Override
    public void snapshot(long checkpoint, OutputStream out) throws Exception {
        DataOutputStream data = new DataOutputStream(out);
        data.writeInt(VERSION);
        Map<String, byte[]> kept = new LinkedHashMap<>();
        data.writeInt(readers.size());
        for (SplitReader reader : readers) {
            byte[] position = reader.ended ? reader.position : reader.reader.position();
            kept.put(reader.id, position);
            data.writeUTF(reader.id);
            data.writeBoolean(reader.ended);
            writeNullable(data, position);
            data.writeLong(reader.maxTime);
        }
        if (!readers.isEmpty()) {
            positions.put(checkpoint, kept);
        }
        data.writeInt(sinks.size());
        for (SinkHandle sink : sinks) {
            sink.pending.put(checkpoint, sink.writer.prepare(checkpoint));
            data.writeInt(sink.pending.size());
            for (Map.Entry<Long, byte[]> e : sink.pending.entrySet()) {
                data.writeLong(e.getKey());
                writeNullable(data, e.getValue());
            }
        }
        // The keys last and without a length, unknown before they are written.
        data.writeBoolean(window != null || process != null);
        if (window != null) {
            window.snapshot(data);
        } else if (process != null) {
            process.snapshot(data);
        }
        data.flush();
    }

    @Override
    public void complete(long checkpoint) throws Exception {
        for (SinkHandle sink : sinks) {
            Iterator<Map.Entry<Long, byte[]>> it =
                    sink.pending.headMap(checkpoint, true).entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Long, byte[]> e = it.next();
                sink.writer.commit(e.getKey(), e.getValue());
                it.remove();
            }
        }
        Map.Entry<Long, Map<String, byte[]>> kept = positions.floorEntry(checkpoint);
        if (kept != null) {
            for (SplitReader reader : readers) {
                byte[] position = kept.getValue().get(reader.id);
                if (reader.reader != null && position != null) {
                    reader.reader.committed(position);
                }
            }
            positions.headMap(checkpoint, true).clear();
        }
    }

    @Override
    public void abort() throws Exception {
        for (SinkHandle sink : sinks) {
            for (Map.Entry<Long, byte[]> e : sink.pending.entrySet()) {
                sink.writer.abort(e.getKey(), e.getValue());
            }
            sink.pending.clear();
        }
    }

    @Override
    public void commitSinks(long number) throws Exception {
        for (SinkHandle sink : sinks) {
            byte[] prepared = sink.writer.prepare(number);
            sink.writer.commit(number, prepared);
        }
    }

    @Override
    public void end(StreamRuntime.Output out) throws Exception {
        this.out = out;
        if (window != null && window.processingTime()) {
            window.advance(Long.MAX_VALUE);
        }
    }

    @Override
    public long lateElements() {
        return late.get();
    }

    @Override
    public void close() {
        for (SplitReader reader : readers) {
            closeQuietly(reader);
        }
        for (SinkHandle sink : sinks) {
            if (sink.writer != null) {
                try {
                    sink.writer.close();
                } catch (IOException | RuntimeException e) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Closing a sink of " + id + ": "
                                    + e.getClass().getSimpleName());
                }
            }
        }
    }

    private void closeQuietly(SplitReader reader) {
        if (reader.reader != null) {
            try {
                reader.reader.close();
            } catch (IOException | RuntimeException e) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Closing a reader of " + id + ": " + e.getClass().getSimpleName());
            }
            reader.reader = null;
        }
    }

    // --- parts --------------------------------------------------------------------------------

    /** One split read by this subtask. */
    private static final class SplitReader {
        final String id;
        StreamSource.Reader<Object> reader;
        byte[] position;
        boolean ended;
        long maxTime = Long.MIN_VALUE;
        /** When the polls of this split started to emit nothing; -1 while they emit. */
        long silentSince = -1;
        /** Whether the current poll emitted. */
        boolean emitted;

        SplitReader(String id) {
            this.id = id;
        }
    }

    /** One sink of this subtask, and what it prepared for checkpoints not complete yet. */
    static final class SinkHandle {
        final StreamSink<Object> sink;
        StreamSink.Writer<Object> writer;
        final TreeMap<Long, byte[]> pending = new TreeMap<>();

        SinkHandle(StreamSink<Object> sink) {
            this.sink = sink;
        }
    }

    /** A serialized key, compared by its bytes. */
    record ByteKey(byte[] bytes) implements Comparable<ByteKey> {
        @Override
        public boolean equals(Object o) {
            return o instanceof ByteKey other && Arrays.equals(bytes, other.bytes);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(bytes);
        }

        @Override
        public int compareTo(ByteKey other) {
            return Arrays.compare(bytes, other.bytes);
        }

        @Override
        public String toString() {
            return "ByteKey[" + bytes.length + " bytes]";
        }
    }

    private record SplitState(boolean ended, byte[] position, long maxTime) {}

    /**
     * A snapshot read back, up to the state of the keys.
     *
     * @param keyed whether that state follows in {@code in}
     */
    private record Restored(
            Map<String, SplitState> splits,
            List<TreeMap<Long, byte[]>> prepared,
            boolean keyed,
            DataInputStream in) {

        static Restored read(InputStream state, int sinks) throws IOException {
            DataInputStream in = new DataInputStream(state);
            int version = in.readInt();
            if (version != VERSION) {
                throw new IOException("Unknown stream snapshot version " + version);
            }
            Map<String, SplitState> splits = new HashMap<>();
            int n = in.readInt();
            for (int i = 0; i < n; i++) {
                String split = in.readUTF();
                boolean ended = in.readBoolean();
                byte[] position = readNullable(in);
                splits.put(split, new SplitState(ended, position, in.readLong()));
            }
            int count = BoundedInput.count(in, 1);
            if (count != sinks) {
                throw new IOException("The snapshot has " + count + " sinks, the stream " + sinks);
            }
            List<TreeMap<Long, byte[]>> prepared = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                TreeMap<Long, byte[]> pending = new TreeMap<>();
                int p = in.readInt();
                for (int j = 0; j < p; j++) {
                    pending.put(in.readLong(), readNullable(in));
                }
                prepared.add(pending);
            }
            return new Restored(splits, prepared, in.readBoolean(), in);
        }
    }

    static void writeNullable(DataOutputStream out, byte[] b) throws IOException {
        if (b == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(b.length);
            out.write(b);
        }
    }

    static byte[] readNullable(DataInputStream in) throws IOException {
        int n = in.readInt();
        if (n == -1) {
            return null;
        }
        // Of a stream, nothing is known to follow: the array grows with what is read.
        byte[] b = in.readNBytes(BoundedInput.checked(in, n, 1));
        if (b.length < n) {
            throw new EOFException();
        }
        return b;
    }

    @Override
    public String toString() {
        return "StreamSubtask[" + id + ", checkpoints "
                + (positions.isEmpty() ? StreamRuntime.NO_CHECKPOINT : positions.lastKey()) + "]";
    }
}
