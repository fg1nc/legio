package io.fginc.legio.stream.api;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.stream.api.StreamSubtask.ByteKey;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeSet;

/**
 * A {@link KeyedProcessFunction} in one keyed subtask: each key's named values, and the timers of
 * all keys in time order. Timers follow the watermark on event time, the clock on processing time.
 */
final class ProcessOperator {

    private final KeyedProcessFunction<Object, Object, Object> function;
    private final boolean eventTime;
    private final StreamSubtask.Collector next;
    private final Serializer serializer;
    private final Clock clock;

    private final Map<ByteKey, Entry> entries = new HashMap<>();
    private final TreeSet<Timer> timers =
            new TreeSet<>(Comparator.comparingLong(Timer::time).thenComparing(Timer::key));
    private long watermark = Long.MIN_VALUE;

    ProcessOperator(
            KeyedProcessFunction<Object, Object, Object> function,
            boolean eventTime,
            StreamSubtask.Collector next,
            Serializer serializer,
            Clock clock) {
        this.function = function;
        this.eventTime = eventTime;
        this.next = next;
        this.serializer = serializer;
        this.clock = clock;
    }

    void element(byte[] key, Object element, long time) throws Exception {
        Entry entry = entry(new ByteKey(key));
        Context context = new Context(entry, time);
        function.process(entry.key, element, context);
        context.flush();
        tidy(entry);
    }

    void watermark(long to) throws Exception {
        watermark = Math.max(watermark, to);
        if (eventTime) {
            fire(to);
        }
    }

    void time(long now) throws Exception {
        if (!eventTime) {
            fire(now);
        }
    }

    long nextTimer() {
        return eventTime || timers.isEmpty() ? Long.MAX_VALUE : timers.first().time();
    }

    private void fire(long upTo) throws Exception {
        while (!timers.isEmpty() && timers.first().time() <= upTo) {
            Timer timer = timers.pollFirst();
            Entry entry = entry(timer.key());
            entry.timers--;
            Context context = new Context(entry, timer.time());
            function.onTimer(entry.key, timer.time(), context);
            context.flush();
            tidy(entry);
        }
    }

    private Entry entry(ByteKey k) {
        Entry entry = entries.get(k);
        if (entry == null) {
            entry = new Entry(k, serializer.fromBytes(k.bytes()));
            entries.put(k, entry);
        }
        return entry;
    }

    /** Forgets a key with no value and no timer. */
    private void tidy(Entry entry) {
        if (entry.values.isEmpty() && entry.timers <= 0) {
            entries.remove(entry.k);
        }
    }

    // --- snapshots ----------------------------------------------------------------------------

    byte[] snapshot() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(entries.size());
            for (Entry entry : entries.values()) {
                StreamSubtask.writeNullable(out, entry.k.bytes());
                out.writeInt(entry.values.size());
                for (Map.Entry<String, Object> v : entry.values.entrySet()) {
                    out.writeUTF(v.getKey());
                    StreamSubtask.writeNullable(out, serializer.toBytes(v.getValue()));
                }
            }
            out.writeInt(timers.size());
            for (Timer timer : timers) {
                out.writeLong(timer.time());
                StreamSubtask.writeNullable(out, timer.key().bytes());
            }
        }
        return bytes.toByteArray();
    }

    void restore(byte[] state) throws IOException {
        if (state == null) {
            return;
        }
        try (DataInputStream in = new BoundedInput(state)) {
            int n = in.readInt();
            for (int i = 0; i < n; i++) {
                Entry entry = entry(new ByteKey(StreamSubtask.readNullable(in)));
                int values = in.readInt();
                for (int j = 0; j < values; j++) {
                    entry.values.put(in.readUTF(), serializer.fromBytes(StreamSubtask.readNullable(in)));
                }
            }
            int t = in.readInt();
            for (int i = 0; i < t; i++) {
                long time = in.readLong();
                ByteKey k = new ByteKey(StreamSubtask.readNullable(in));
                if (timers.add(new Timer(time, k))) {
                    entry(k).timers++;
                }
            }
        }
    }

    private record Timer(long time, ByteKey key) {}

    /** One key's values and how many timers it has. */
    private static final class Entry {
        final ByteKey k;
        final Object key;
        final Map<String, Object> values = new LinkedHashMap<>();
        int timers;

        Entry(ByteKey k, Object key) {
            this.k = k;
            this.key = key;
        }
    }

    /** What one call sees; what it emits goes downstream once the call returns. */
    private final class Context implements KeyedProcessFunction.Context<Object, Object> {
        private final Entry entry;
        private final long timestamp;
        private final java.util.List<Object> emitted = new java.util.ArrayList<>();

        Context(Entry entry, long timestamp) {
            this.entry = entry;
            this.timestamp = timestamp;
        }

        void flush() throws Exception {
            for (Object e : emitted) {
                next.collect(e, timestamp);
            }
        }

        @Override
        public Object key() {
            return entry.key;
        }

        @Override
        public long timestamp() {
            return timestamp;
        }

        @Override
        public long watermark() {
            return watermark;
        }

        @Override
        public long processingTime() {
            return clock.millis();
        }

        @Override
        public <S> KeyedProcessFunction.ValueState<S> state(String name) {
            java.util.Objects.requireNonNull(name, "name");
            return new KeyedProcessFunction.ValueState<>() {
                @Override
                @SuppressWarnings("unchecked")
                public S value() {
                    return (S) entry.values.get(name);
                }

                @Override
                public void update(S value) {
                    if (value == null) {
                        entry.values.remove(name);
                    } else {
                        entry.values.put(name, value);
                    }
                }
            };
        }

        @Override
        public void registerTimer(long time) {
            if (timers.add(new Timer(time, entry.k))) {
                entry.timers++;
            }
        }

        @Override
        public void deleteTimer(long time) {
            if (timers.remove(new Timer(time, entry.k))) {
                entry.timers--;
            }
        }

        @Override
        public void emit(Object element) {
            emitted.add(element);
        }
    }
}
