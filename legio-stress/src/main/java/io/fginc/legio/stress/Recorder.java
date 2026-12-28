package io.fginc.legio.stress;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * What the load workers measure: per phase (a ramp step or the plateau), the latencies and errors of
 * each operation; per second of the run, the operations and errors, for the charts and the fault
 * windows.
 */
final class Recorder {
    static final int MAX_SECONDS = 6 * 3600;

    /** One phase being measured. */
    static final class Phase {
        final String name;
        final int concurrency;
        final long startNanos;
        final Map<Workload.Op, Latencies> latencies = new EnumMap<>(Workload.Op.class);
        final Map<Workload.Op, LongAdder> errors = new EnumMap<>(Workload.Op.class);

        Phase(String name, int concurrency, long startNanos) {
            this.name = name;
            this.concurrency = concurrency;
            this.startNanos = startNanos;
            for (Workload.Op op : Workload.Op.values()) {
                latencies.put(op, new Latencies());
                errors.put(op, new LongAdder());
            }
        }
    }

    private final long originNanos;
    private final AtomicReference<Phase> current = new AtomicReference<>();
    private final List<Results.Step> finished = new ArrayList<>();
    private final AtomicLongArray ops = new AtomicLongArray(MAX_SECONDS);
    private final AtomicLongArray errors = new AtomicLongArray(MAX_SECONDS);

    Recorder(long originNanos) {
        this.originNanos = originNanos;
    }

    long second(long nanos) {
        return Math.max(0, (nanos - originNanos) / 1_000_000_000L);
    }

    long now() {
        return second(System.nanoTime());
    }

    /** Ends the current phase, if any, and starts another. */
    synchronized void phase(String name, int concurrency) {
        long now = System.nanoTime();
        Phase previous = current.getAndSet(new Phase(name, concurrency, now));
        if (previous != null) finished.add(close(previous, now));
    }

    synchronized void end() {
        Phase previous = current.getAndSet(null);
        if (previous != null) finished.add(close(previous, System.nanoTime()));
    }

    synchronized List<Results.Step> steps() {
        return List.copyOf(finished);
    }

    void record(Workload.Op op, long startNanos, long endNanos, boolean success) {
        Phase phase = current.get();
        int second = (int) Math.min(MAX_SECONDS - 1, second(endNanos));
        if (success) ops.incrementAndGet(second);
        else errors.incrementAndGet(second);
        if (phase == null) return;
        if (success) phase.latencies.get(op).record((endNanos - startNanos) / 1000);
        else phase.errors.get(op).increment();
    }

    long[] opsPerSecond(int seconds) {
        return copy(ops, seconds);
    }

    long[] errorsPerSecond(int seconds) {
        return copy(errors, seconds);
    }

    long errorsBetween(long from, long to) {
        long sum = 0;
        for (long s = Math.max(0, from); s <= Math.min(MAX_SECONDS - 1, to); s++) sum += errors.get((int) s);
        return sum;
    }

    private static long[] copy(AtomicLongArray array, int seconds) {
        long[] out = new long[Math.min(seconds, MAX_SECONDS)];
        for (int i = 0; i < out.length; i++) out[i] = array.get(i);
        return out;
    }

    private Results.Step close(Phase phase, long endNanos) {
        var all = new Latencies();
        var perOp = new ArrayList<Results.OpStats>();
        long errorCount = 0;
        for (Workload.Op op : Workload.Op.values()) {
            var latencies = phase.latencies.get(op);
            long failed = phase.errors.get(op).sum();
            all.addAll(latencies);
            errorCount += failed;
            if (latencies.count() + failed > 0) perOp.add(Results.OpStats.of(op.id, latencies, failed));
        }
        perOp.addFirst(Results.OpStats.of("all", all, errorCount));
        return new Results.Step(
                phase.name,
                phase.concurrency,
                second(phase.startNanos),
                (endNanos - phase.startNanos) / 1e9,
                List.copyOf(perOp));
    }
}
