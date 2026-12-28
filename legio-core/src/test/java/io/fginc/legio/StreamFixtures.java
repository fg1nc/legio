package io.fginc.legio;

import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.StreamSource;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A deterministic source and a two-phase sink for stream tests, real nodes and simulations alike.
 * Neither blocks: a simulated node must only wait through its scheduler.
 */
public final class StreamFixtures {

    /** What each {@link CollectSink} committed, by sink name. */
    private static final Map<String, Collected> SINKS = new ConcurrentHashMap<>();

    /** The gates {@link #release released}, by name; see {@link ListSource#holding}. */
    private static final Set<String> RELEASED = ConcurrentHashMap.newKeySet();

    private StreamFixtures() {}

    /** An element and its event time. */
    public record Timed<T>(T element, long time) implements Serializable {}

    /** What sink {@code name} committed so far, in commit order; empty when it committed nothing. */
    public static List<Object> committed(String name) {
        Collected c = SINKS.get(name);
        if (c == null) {
            return List.of();
        }
        synchronized (c.committed) {
            return List.copyOf(c.committed);
        }
    }

    /** Forgets sink {@code name}. */
    public static void forget(String name) {
        SINKS.remove(name);
    }

    /** Lets the splits held at gate {@code name} read their last element; see {@link ListSource#holding}. */
    public static void release(String name) {
        RELEASED.add(name);
    }

    /**
     * A source of fixed elements, one list per split: each poll emits up to {@code perPoll}
     * elements of the split with their time; the position is the index of the next one. Once a split
     * is read, it ends, unless the source is {@code endless}: it then stays open and emits nothing.
     */
    public static final class ListSource<T> implements StreamSource<T, ListSource.Part<T>> {
        private static final long serialVersionUID = 1L;

        private final List<List<Timed<T>>> splits;
        private final int perPoll;
        private final boolean endless;
        private final List<List<String>> preferred;
        private final int idlePolls;
        private final String gate;
        private final Set<Integer> held;

        public ListSource(List<List<Timed<T>>> splits, int perPoll, boolean endless) {
            this(splits, perPoll, endless, List.of(), 0);
        }

        public ListSource(
                List<List<Timed<T>>> splits,
                int perPoll,
                boolean endless,
                List<List<String>> preferred,
                int idlePolls) {
            this(splits, perPoll, endless, preferred, idlePolls, null, Set.of());
        }

        private ListSource(
                List<List<Timed<T>>> splits,
                int perPoll,
                boolean endless,
                List<List<String>> preferred,
                int idlePolls,
                String gate,
                Set<Integer> held) {
            this.splits = splits.stream().map(l -> List.copyOf(l)).toList();
            this.perPoll = perPoll;
            this.endless = endless;
            this.preferred = preferred;
            this.idlePolls = idlePolls;
            this.gate = gate;
            this.held = Set.copyOf(held);
        }

        /** This source, emitting nothing during {@code idlePolls} polls after each poll that emits: it lasts longer. */
        public ListSource<T> paced(int idlePolls) {
            return new ListSource<>(splits, perPoll, endless, preferred, idlePolls, gate, held);
        }

        /** This source, split {@code i} preferring the members {@code preferred.get(i)}. */
        public ListSource<T> preferring(List<List<String>> preferred) {
            return new ListSource<>(splits, perPoll, endless, preferred, idlePolls, gate, held);
        }

        /**
         * This source, the splits {@code held} stopping before their last element until
         * {@link StreamFixtures#release release(gate)}: they stay open, emitting nothing, however fast
         * the machine reads the rest. Polls do not block while they wait.
         */
        public ListSource<T> holding(String gate, Set<Integer> held) {
            return new ListSource<>(splits, perPoll, endless, preferred, idlePolls, gate, held);
        }

        /** {@code count} numbers per split, number {@code k} of split {@code s} being {@code s * count + k} at time {@code k * step}. */
        public static ListSource<Long> numbers(int splits, int count, long step, int perPoll, boolean endless) {
            List<List<Timed<Long>>> all = new ArrayList<>();
            for (int s = 0; s < splits; s++) {
                List<Timed<Long>> part = new ArrayList<>();
                for (int k = 0; k < count; k++) {
                    part.add(new Timed<>((long) s * count + k, k * step));
                }
                all.add(part);
            }
            return new ListSource<>(all, perPoll, endless);
        }

        /** A part of the source. */
        public record Part<T>(String id, List<Timed<T>> elements, List<String> preferredMembers) implements Split {}

        @Override
        public List<Part<T>> splits(TaskContext task) {
            List<Part<T>> parts = new ArrayList<>();
            for (int i = 0; i < splits.size(); i++) {
                parts.add(new Part<>("part-" + i, splits.get(i), i < preferred.size() ? preferred.get(i) : List.of()));
            }
            return parts;
        }

        @Override
        public Reader<T> open(Part<T> split, byte[] position, TaskContext task) {
            int start = position == null ? 0 : ByteBuffer.wrap(position).getInt();
            boolean holds =
                    gate != null && held.contains(Integer.parseInt(split.id().substring("part-".length())));
            return new Reader<>() {
                private int next = start;
                private int polls;

                @Override
                public boolean poll(Duration maxWait, Emitter<T> out) {
                    if (polls++ % (idlePolls + 1) != 0) {
                        return true;
                    }
                    int size = split.elements().size();
                    int limit = holds && !RELEASED.contains(gate) ? Math.max(0, size - 1) : size;
                    if (next >= limit && next < size) {
                        return true; // held before its last element
                    }
                    int end = Math.min(limit, next + perPoll);
                    for (; next < end; next++) {
                        Timed<T> t = split.elements().get(next);
                        out.emit(t.element(), t.time());
                    }
                    return endless || next < split.elements().size();
                }

                @Override
                public byte[] position() {
                    return ByteBuffer.allocate(4).putInt(next).array();
                }
            };
        }

        @Override
        public String describe() {
            return splits.size() + " lists";
        }
    }

    /**
     * Collects what it writes in memory, by sink name: {@code prepare} sets the elements written
     * aside under a new name, {@code commit} adds them to {@link #committed}, once.
     */
    public static final class CollectSink<T> implements StreamSink<T> {
        private static final long serialVersionUID = 1L;

        private final String name;

        public CollectSink(String name) {
            this.name = name;
        }

        @Override
        public Writer<T> open(int subtask, int parallelism, TaskContext task) {
            Collected collected = SINKS.computeIfAbsent(name, n -> new Collected());
            String incarnation = UUID.randomUUID().toString();
            return new Writer<>() {
                private final List<Object> buffer = new ArrayList<>();

                @Override
                public void write(T element) {
                    buffer.add(element);
                }

                @Override
                public byte[] prepare(long checkpoint) {
                    String key = subtask + "/" + checkpoint + "/" + incarnation;
                    collected.prepared.put(key, new ArrayList<>(buffer));
                    buffer.clear();
                    return key.getBytes(StandardCharsets.UTF_8);
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {
                    List<Object> elements = collected.prepared.remove(new String(prepared, StandardCharsets.UTF_8));
                    if (elements != null) {
                        synchronized (collected.committed) {
                            collected.committed.addAll(elements);
                        }
                    }
                }
            };
        }

        @Override
        public String describe() {
            return "memory '" + name + "'";
        }
    }

    private static final class Collected {
        final List<Object> committed = Collections.synchronizedList(new ArrayList<>());
        final Map<String, List<Object>> prepared = new ConcurrentHashMap<>();
    }
}
