package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.DatasetEngine.SlowTask;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** One summary per stage. Never keep per-attempt history or the matrix of shuffle sizes. */
record StageMetrics(
        long durationMicros,
        long shuffleBytes,
        long receivedBytes,
        long retries,
        List<SlowTask> slowest,
        byte[] launched) {
    private static final int LIMIT = 3;
    static final StageMetrics UNKNOWN = new StageMetrics(-1, -1, -1, -1, List.of(), new byte[0]);

    /** Counters accumulate over successive rounds, even when output has to be recomputed. */
    static final class Round {
        private final long startNanos;
        private final long priorMicros;
        private final BitSet launched;
        private final List<SlowTask> slowest;
        private long bytes;
        private long received;
        private long retries;

        Round(StageMetrics prior, long startNanos) {
            this.startNanos = startNanos;
            priorMicros = Math.max(0, prior.durationMicros);
            bytes = Math.max(0, prior.shuffleBytes);
            received = Math.max(0, prior.receivedBytes);
            retries = Math.max(0, prior.retries);
            slowest = new ArrayList<>(prior.slowest);
            launched = BitSet.valueOf(prior.launched);
        }

        void launch(int[] units) {
            for (int unit : units) {
                if (launched.get(unit)) retries++;
                launched.set(unit);
            }
        }

        void accepted(TaskOutcome.Done done, Adaptation.Unit unit) {
            for (long size : done.sizes()) bytes += size;
            received += Math.max(0, done.receivedBytes());
            if (done.durationMicros() < 0
                    || (slowest.size() == LIMIT && slowest.getLast().durationMicros() >= done.durationMicros())) return;
            slowest.add(new SlowTask(
                    unit.id(),
                    unit.partitions()[0],
                    unit.partitions().length,
                    unit.piece(),
                    unit.pieces(),
                    done.durationMicros()));
            slowest.sort(Comparator.comparingLong(SlowTask::durationMicros).reversed());
            if (slowest.size() > LIMIT) slowest.removeLast();
        }

        StageMetrics snapshot(long nowNanos) {
            return new StageMetrics(
                    priorMicros + (nowNanos - startNanos) / 1000,
                    bytes,
                    received,
                    retries,
                    List.copyOf(slowest),
                    launched.toByteArray());
        }
    }

    static void write(DataOutput out, Map<Integer, StageMetrics> metrics, boolean running) throws IOException {
        if (metrics.isEmpty()) return;
        out.writeInt(metrics.size());
        for (var entry : metrics.entrySet()) {
            StageMetrics stage = entry.getValue();
            out.writeInt(entry.getKey());
            out.writeLong(stage.durationMicros);
            out.writeLong(stage.shuffleBytes);
            out.writeLong(stage.receivedBytes);
            out.writeLong(stage.retries);
            Fields.writeBytes(out, running ? stage.launched : new byte[0]);
            out.writeByte(stage.slowest.size());
            for (SlowTask task : stage.slowest) {
                out.writeInt(task.unit());
                out.writeInt(task.partition());
                out.writeInt(task.partitionCount());
                out.writeInt(task.piece());
                out.writeInt(task.pieces());
                out.writeLong(task.durationMicros());
            }
        }
    }

    static Map<Integer, StageMetrics> read(DataInput in) throws IOException {
        int count = BoundedInput.count(in, 1);
        Map<Integer, StageMetrics> metrics = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            int id = in.readInt();
            long duration = in.readLong();
            long bytes = in.readLong();
            long received = in.readLong();
            long retries = in.readLong();
            byte[] launched = Fields.readBytes(in);
            int size = in.readUnsignedByte();
            if (size > LIMIT || launched == null) throw new IOException("Invalid stage metrics");
            List<SlowTask> slowest = new ArrayList<>(size);
            for (int j = 0; j < size; j++) {
                slowest.add(new SlowTask(
                        in.readInt(), in.readInt(), in.readInt(), in.readInt(), in.readInt(), in.readLong()));
            }
            metrics.put(id, new StageMetrics(duration, bytes, received, retries, List.copyOf(slowest), launched));
        }
        return metrics;
    }
}
