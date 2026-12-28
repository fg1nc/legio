package io.fginc.legio.stream.api;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.stream.api.StreamSubtask.ByteKey;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The windows of one keyed subtask: each key's open windows with their accumulations, and when
 * each key next needs a look (a window to fire, a window to drop).
 *
 * <p>Time is the watermark on event time, the clock minus one millisecond on processing time: a
 * window {@code [start, end)} fires once time reaches {@code end - 1}, and is dropped once time
 * reaches {@code end - 1 + lateness}. An element whose every window is dropped is late.
 */
final class WindowOperator {

    private final Windows windows;
    private final long lateness;
    private final StreamAggregator<Object, Object, Object> aggregator;
    private final StreamSubtask.Collector next;
    private final StreamSubtask.SinkHandle lateSink;
    private final AtomicLong late;
    private final Serializer serializer;

    private final Map<ByteKey, KeyWindows> keys = new HashMap<>();
    /** Time → the keys that need a look then. A key may be listed at a time it no longer needs. */
    private final TreeMap<Long, Set<ByteKey>> due = new TreeMap<>();

    private long time = Long.MIN_VALUE;

    WindowOperator(
            StreamPlan.WindowStep step,
            StreamSubtask.Collector next,
            StreamSubtask.SinkHandle lateSink,
            AtomicLong late,
            Serializer serializer) {
        this.windows = step.windows();
        this.lateness = windows.isProcessingTime() ? 0 : step.allowedLateness();
        this.aggregator = step.aggregator();
        this.next = next;
        this.lateSink = lateSink;
        this.late = late;
        this.serializer = serializer;
    }

    boolean processingTime() {
        return windows.isProcessingTime();
    }

    /** One element of the key serialized as {@code key}, at event time {@code eventTime}. */
    void element(byte[] key, Object element, long eventTime, long now) throws Exception {
        long t = windows.isProcessingTime() || eventTime == Long.MIN_VALUE ? now : eventTime;
        ByteKey k = new ByteKey(key);
        KeyWindows kw = keys.get(k);
        if (kw == null) {
            kw = new KeyWindows(serializer.fromBytes(key));
        }
        boolean added = windows.kind() == Windows.Kind.SESSION ? session(k, kw, element, t) : fixed(k, kw, element, t);
        if (!kw.windows.isEmpty()) {
            keys.put(k, kw);
        }
        if (!added) {
            late.incrementAndGet();
            if (lateSink != null) {
                lateSink.writer.write(element);
            }
        }
    }

    private boolean fixed(ByteKey k, KeyWindows kw, Object element, long t) throws Exception {
        long size = windows.sizeMillis();
        long slide = windows.slideMillis();
        boolean added = false;
        for (long start = t - Math.floorMod(t, slide); start > t - size; start -= slide) {
            long maxTime = start + size - 1;
            if (expired(maxTime)) {
                continue;
            }
            Window w = kw.windows.get(start);
            if (w == null) {
                w = new Window(start, start + size, aggregator.zero());
                kw.windows.put(start, w);
            }
            w.acc = aggregator.add(w.acc, element);
            added = true;
            if (w.fired) {
                fire(kw, w);
            } else {
                register(k, maxTime);
            }
        }
        return added;
    }

    /**
     * Adds the element's session {@code [t, t + gap)} to the key's sessions, merged with each it
     * overlaps. The element is late only when the merged session is dropped already: an element out
     * of order but inside a session still open joins it.
     */
    private boolean session(ByteKey k, KeyWindows kw, Object element, long t) throws Exception {
        long gap = windows.sizeMillis();
        long start = t;
        long end = t + gap;
        List<Window> overlapping = new ArrayList<>();
        // Sessions of a key never overlap one another: one pass in start order finds those that touch.
        for (Window w : kw.windows.values()) {
            if (w.start < end && start < w.end) {
                overlapping.add(w);
                start = Math.min(start, w.start);
                end = Math.max(end, w.end);
            }
        }
        if (overlapping.isEmpty() && expired(end - 1)) {
            return false;
        }
        Window merged = new Window(start, end, aggregator.add(aggregator.zero(), element));
        boolean fired = false;
        for (Window w : overlapping) {
            kw.windows.remove(w.start);
            merged.acc = aggregator.merge(w.acc, merged.acc);
            fired |= w.fired;
        }
        kw.windows.put(merged.start, merged);
        if (fired && merged.end - 1 <= time) {
            merged.fired = true;
            fire(kw, merged);
            register(k, merged.end - 1 + lateness);
        } else {
            register(k, merged.end - 1);
        }
        return true;
    }

    /** Whether a window ending at {@code maxTime} is dropped already. */
    private boolean expired(long maxTime) {
        return time != Long.MIN_VALUE && time >= maxTime + lateness;
    }

    /** Time went up to {@code to}: windows fire, old ones are dropped. */
    void advance(long to) throws Exception {
        if (to <= time) {
            return;
        }
        time = to;
        while (!due.isEmpty() && due.firstKey() <= to) {
            for (ByteKey k : due.pollFirstEntry().getValue()) {
                KeyWindows kw = keys.get(k);
                if (kw == null) {
                    continue;
                }
                Iterator<Window> it = kw.windows.values().iterator();
                long nextDue = Long.MAX_VALUE;
                while (it.hasNext()) {
                    Window w = it.next();
                    long maxTime = w.end - 1;
                    if (!w.fired && maxTime <= to) {
                        w.fired = true;
                        fire(kw, w);
                    }
                    if (w.fired && maxTime + lateness <= to) {
                        it.remove();
                    } else {
                        nextDue = Math.min(nextDue, w.fired ? maxTime + lateness : maxTime);
                    }
                }
                if (kw.windows.isEmpty()) {
                    keys.remove(k);
                } else {
                    register(k, nextDue);
                }
            }
        }
    }

    /** The first time a key needs a look; {@link Long#MAX_VALUE} when no window is open. */
    long nextDue() {
        return due.isEmpty() ? Long.MAX_VALUE : due.firstKey();
    }

    private void register(ByteKey k, long at) {
        due.computeIfAbsent(at, t -> new HashSet<>()).add(k);
    }

    private void fire(KeyWindows kw, Window w) throws Exception {
        next.collect(new WindowResult<>(kw.key, w.start, w.end, aggregator.result(w.acc)), w.end - 1);
    }

    // --- snapshots ----------------------------------------------------------------------------

    /** The open windows and the time reached: a restored operator drops what this one dropped. */
    byte[] snapshot() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeLong(time);
            out.writeInt(keys.size());
            for (Map.Entry<ByteKey, KeyWindows> e : keys.entrySet()) {
                StreamSubtask.writeNullable(out, e.getKey().bytes());
                out.writeInt(e.getValue().windows.size());
                for (Window w : e.getValue().windows.values()) {
                    out.writeLong(w.start);
                    out.writeLong(w.end);
                    out.writeBoolean(w.fired);
                    StreamSubtask.writeNullable(out, w.acc == null ? null : serializer.toBytes(w.acc));
                }
            }
        }
        return bytes.toByteArray();
    }

    void restore(byte[] state) throws IOException {
        if (state == null) {
            return;
        }
        try (DataInputStream in = new BoundedInput(state)) {
            // Every window due by then had fired or gone before the snapshot. The clock of
            // processing time is the member's own: it starts again from there.
            long reached = in.readLong();
            if (!windows.isProcessingTime()) {
                time = reached;
            }
            int n = in.readInt();
            for (int i = 0; i < n; i++) {
                byte[] key = StreamSubtask.readNullable(in);
                ByteKey k = new ByteKey(key);
                KeyWindows kw = new KeyWindows(serializer.fromBytes(key));
                int count = in.readInt();
                long nextDue = Long.MAX_VALUE;
                for (int j = 0; j < count; j++) {
                    Window w = new Window(in.readLong(), in.readLong(), null);
                    w.fired = in.readBoolean();
                    byte[] acc = StreamSubtask.readNullable(in);
                    w.acc = acc == null ? null : serializer.fromBytes(acc);
                    kw.windows.put(w.start, w);
                    nextDue = Math.min(nextDue, w.fired ? w.end - 1 + lateness : w.end - 1);
                }
                keys.put(k, kw);
                register(k, nextDue);
            }
        }
    }

    /** The open windows of one key, by start. */
    private static final class KeyWindows {
        final Object key;
        final TreeMap<Long, Window> windows = new TreeMap<>();

        KeyWindows(Object key) {
            this.key = key;
        }
    }

    private static final class Window {
        long start;
        long end;
        Object acc;
        boolean fired;

        Window(long start, long end, Object acc) {
            this.start = start;
            this.end = end;
            this.acc = acc;
        }
    }
}
