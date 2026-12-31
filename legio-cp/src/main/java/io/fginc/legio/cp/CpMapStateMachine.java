package io.fginc.legio.cp;

import static io.fginc.legio.cp.CpMapProtocol.COMMITTED;
import static io.fginc.legio.cp.CpMapProtocol.CONFLICT;
import static io.fginc.legio.cp.CpMapProtocol.DESTROY;
import static io.fginc.legio.cp.CpMapProtocol.KEYS;
import static io.fginc.legio.cp.CpMapProtocol.MAPS;
import static io.fginc.legio.cp.CpMapProtocol.MAPS_PAGE;
import static io.fginc.legio.cp.CpMapProtocol.MAPS_PAGE_BYTES;
import static io.fginc.legio.cp.CpMapProtocol.MEASURES;
import static io.fginc.legio.cp.CpMapProtocol.READ;
import static io.fginc.legio.cp.CpMapProtocol.SIZE;
import static io.fginc.legio.cp.CpMapProtocol.SNAPSHOT_FORMAT;
import static io.fginc.legio.cp.CpMapProtocol.TRANSACTION;
import static io.fginc.legio.cp.CpMapProtocol.UNKNOWN;
import static io.fginc.legio.cp.CpMapProtocol.VALIDATE;

import io.fginc.legio.cp.CpMapProtocol.In;
import io.fginc.legio.cp.CpMapProtocol.Out;
import io.fginc.legio.spi.StateMachine;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * The CP maps of a Raft group: every map by name, each key with its value and its version, the log
 * index of the command that last wrote it (an absent key has version 0). A version therefore never
 * comes back once the key changed, which is what optimistic transactions check.
 *
 * <p>A transaction ({@link CpMapProtocol#TRANSACTION}) applies all its writes, or none when one of
 * the versions it read or one of the values it expects is no longer the key's. Its answer is kept
 * under its id for {@link #DONE_RETENTION_MILLIS} of log time, so that a submit retried after a lost
 * answer gets the first answer instead of applying again. The answers kept are bounded, at most
 * {@link #MAX_DONE} of them and {@link #MAX_DONE_BYTES} bytes (the answer of a {@code put} holds the
 * value it replaced, that of a {@code putIfAbsent} the value it found): past either, the oldest are
 * forgotten early. A transaction sent again whose answer is not known, while an answer of the
 * retention was forgotten early, may have applied: it applies nothing and answers {@link
 * CpMapProtocol#UNKNOWN}.
 *
 * <p>Everything is ordered (maps by name, keys by their bytes, answers by arrival), so that the
 * snapshot is the same on every member.
 */
final class CpMapStateMachine implements StateMachine {

    /**
     * How long, in the time of the log, the answer of a transaction stays known by its id. A client
     * retries a submit with the same id well within it (a few operation timeouts).
     */
    static final long DONE_RETENTION_MILLIS = 5 * 60_000L;

    /** Answers kept at most. */
    static final int MAX_DONE = 10_000;

    /** Bytes of answers and ids kept at most. */
    static final long MAX_DONE_BYTES = 4L * 1024 * 1024;

    /** Bytes an answer kept takes besides its id and its bytes, as counted against {@link #MAX_DONE_BYTES}. */
    private static final int DONE_OVERHEAD = 16;

    /** A value and the log index that wrote it. */
    private record Entry(byte[] value, long version) {}

    /** The answer of a transaction applied at {@code time}. */
    private record Done(long time, byte[] answer) {}

    private static long bytes(String id, Done d) {
        return DONE_OVERHEAD + 2L * id.length() + d.answer().length;
    }

    /** A key's bytes, ordered and compared by content. */
    record Key(byte[] bytes) implements Comparable<Key> {
        @Override
        public boolean equals(Object o) {
            return o instanceof Key k && Arrays.equals(bytes, k.bytes);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(bytes);
        }

        @Override
        public int compareTo(Key o) {
            return Arrays.compareUnsigned(bytes, o.bytes);
        }

        @Override
        public String toString() {
            return "Key" + Arrays.toString(bytes);
        }
    }

    private final TreeMap<String, TreeMap<Key, Entry>> maps = new TreeMap<>();
    /** Answers by transaction id, oldest first. */
    private final LinkedHashMap<String, Done> done = new LinkedHashMap<>();
    /** The bytes of {@link #done}, as {@link #bytes} counts them. */
    private long doneBytes;
    /** The latest time of an answer forgotten before its retention ended; {@link Long#MIN_VALUE} when none. */
    private long forgottenUpTo = Long.MIN_VALUE;

    /** A key of a map, with a version or a value: a read, an expectation or a write. */
    private record Item(String map, Key key, long version, byte[] value) {}

    /** A {@link CpMapProtocol#TRANSACTION} command, decoded. */
    private record Transaction(
            String id, boolean resent, List<Item> reads, List<Item> expected, List<Item> writes, boolean previous) {

        /** Decodes a whole command; refuses anything else. */
        static Transaction decode(byte[] command) {
            In in = new In(command);
            byte type = in.readByte();
            if (type != TRANSACTION) {
                throw new IllegalArgumentException("Unknown CP map command " + type);
            }
            String id = in.readString();
            boolean resent = in.readBoolean();
            List<Item> reads = new ArrayList<>();
            for (int i = in.readCount(); i > 0; i--) {
                reads.add(new Item(in.readString(), new Key(key(in)), in.readLong(), null));
            }
            List<Item> expected = new ArrayList<>();
            for (int i = in.readCount(); i > 0; i--) {
                expected.add(new Item(in.readString(), new Key(key(in)), 0, in.readBytes()));
            }
            List<Item> writes = new ArrayList<>();
            for (int i = in.readCount(); i > 0; i--) {
                writes.add(new Item(in.readString(), new Key(key(in)), 0, in.readBytes()));
            }
            boolean previous = in.readBoolean();
            in.end();
            return new Transaction(id, resent, reads, expected, writes, previous);
        }

        private static byte[] key(In in) {
            byte[] key = in.readBytes();
            if (key == null) {
                throw new IllegalArgumentException("A null key");
            }
            return key;
        }
    }

    /** A {@link CpMapProtocol#DESTROY} command, decoded. */
    private record Destruction(String id, boolean resent, String map) {
        static Destruction decode(byte[] command) {
            In in = new In(command);
            in.readByte();
            Destruction d = new Destruction(in.readString(), in.readBoolean(), in.readString());
            in.end();
            return d;
        }
    }

    private static boolean destroys(byte[] command) {
        return command.length > 0 && command[0] == DESTROY;
    }

    @Override
    public void check(byte[] command) {
        if (destroys(command)) Destruction.decode(command);
        else Transaction.decode(command);
    }

    @Override
    public byte[] apply(long index, long time, byte[] command) {
        if (destroys(command)) {
            Destruction d = Destruction.decode(command);
            return once(
                    time,
                    d.id(),
                    d.resent(),
                    () -> new Out()
                            .writeByte(COMMITTED)
                            .writeBoolean(maps.remove(d.map()) != null)
                            .toByteArray());
        }
        Transaction t = Transaction.decode(command);
        return once(time, t.id(), t.resent(), () -> transaction(index, t));
    }

    /** Applies the command {@code id}, or gives its first answer again. */
    private byte[] once(long time, String id, boolean resent, Supplier<byte[]> command) {
        forget(time);
        Done known = done.get(id);
        if (known != null) {
            return known.answer();
        }
        if (resent && forgottenUpTo != Long.MIN_VALUE && forgottenUpTo >= time - DONE_RETENTION_MILLIS) {
            return new Out().writeByte(UNKNOWN).toByteArray();
        }
        byte[] answer = command.get();
        remember(id, new Done(time, answer));
        return answer;
    }

    /** Keeps {@code answer}, then forgets the oldest answers past the bounds. */
    private void remember(String id, Done answer) {
        done.put(id, answer);
        doneBytes += bytes(id, answer);
        Iterator<Map.Entry<String, Done>> it = done.entrySet().iterator();
        while ((done.size() > MAX_DONE || doneBytes > MAX_DONE_BYTES) && it.hasNext()) {
            Map.Entry<String, Done> oldest = it.next();
            forgottenUpTo = Math.max(forgottenUpTo, oldest.getValue().time());
            doneBytes -= bytes(oldest.getKey(), oldest.getValue());
            it.remove();
        }
    }

    private byte[] transaction(long index, Transaction t) {
        boolean conflict = false;
        for (Item read : t.reads()) {
            Entry e = entry(read.map(), read.key());
            conflict |= (e == null ? 0 : e.version()) != read.version();
        }
        for (Item expected : t.expected()) {
            Entry e = entry(expected.map(), expected.key());
            conflict |= !Arrays.equals(e == null ? null : e.value(), expected.value());
        }
        if (conflict) {
            Out refused = new Out().writeByte(CONFLICT);
            if (t.previous()) {
                refused.writeInt(t.expected().size());
                for (Item expected : t.expected()) {
                    Entry e = entry(expected.map(), expected.key());
                    refused.writeBytes(e == null ? null : e.value());
                }
            }
            return refused.toByteArray();
        }
        Out out = new Out().writeByte(COMMITTED);
        if (t.previous()) {
            out.writeInt(t.writes().size());
        }
        for (Item write : t.writes()) {
            Entry old = write(write.map(), write.key(), write.value(), index);
            if (t.previous()) {
                out.writeBytes(old == null ? null : old.value());
            }
        }
        return out.toByteArray();
    }

    /** Sets or removes a key; returns what it held. */
    private Entry write(String name, Key key, byte[] value, long index) {
        if (value == null) {
            TreeMap<Key, Entry> map = maps.get(name);
            if (map == null) {
                return null;
            }
            Entry old = map.remove(key);
            if (map.isEmpty()) {
                maps.remove(name);
            }
            return old;
        }
        return maps.computeIfAbsent(name, n -> new TreeMap<>()).put(key, new Entry(value, index));
    }

    private Entry entry(String name, Key key) {
        TreeMap<Key, Entry> map = maps.get(name);
        return map == null ? null : map.get(key);
    }

    /** Drops the answers older than the retention. */
    private void forget(long time) {
        Iterator<Map.Entry<String, Done>> it = done.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, Done> oldest = it.next();
            if (oldest.getValue().time() >= time - DONE_RETENTION_MILLIS) {
                return;
            }
            doneBytes -= bytes(oldest.getKey(), oldest.getValue());
            it.remove();
        }
    }

    /** The answers kept, for tests. */
    int answersKept() {
        return done.size();
    }

    @Override
    public byte[] query(byte[] query) {
        In in = new In(query);
        byte type = in.readByte();
        return switch (type) {
            case READ -> {
                int count = in.readInt();
                Out out = new Out().writeInt(count);
                for (int i = 0; i < count; i++) {
                    Entry e = entry(in.readString(), new Key(in.readBytes()));
                    out.writeBytes(e == null ? null : e.value()).writeLong(e == null ? 0 : e.version());
                }
                yield out.toByteArray();
            }
            case VALIDATE -> {
                int count = in.readInt();
                boolean unchanged = true;
                for (int i = 0; i < count; i++) {
                    Entry e = entry(in.readString(), new Key(in.readBytes()));
                    unchanged &= (e == null ? 0 : e.version()) == in.readLong();
                }
                yield new Out().writeBoolean(unchanged).toByteArray();
            }
            case SIZE -> {
                TreeMap<Key, Entry> map = maps.get(in.readString());
                yield new Out().writeInt(map == null ? 0 : map.size()).toByteArray();
            }
            case KEYS -> {
                TreeMap<Key, Entry> map = maps.get(in.readString());
                Out out = new Out().writeInt(map == null ? 0 : map.size());
                if (map != null) {
                    for (Key k : map.keySet()) {
                        out.writeBytes(k.bytes());
                    }
                }
                yield out.toByteArray();
            }
            case MAPS -> {
                var from =
                        maps.tailMap(in.readString(), in.readBoolean()).keySet().iterator();
                List<String> names = new ArrayList<>();
                int bytes = 0;
                while (from.hasNext() && names.size() < MAPS_PAGE && bytes < MAPS_PAGE_BYTES) {
                    names.add(from.next());
                    bytes += names.getLast().length();
                }
                Out out = new Out().writeBoolean(from.hasNext()).writeInt(names.size());
                names.forEach(out::writeString);
                yield out.toByteArray();
            }
            case MEASURES -> {
                TreeMap<Key, Entry> map = maps.getOrDefault(in.readString(), new TreeMap<>());
                long bytes = 0;
                for (Map.Entry<Key, Entry> e : map.entrySet())
                    bytes += e.getKey().bytes().length + e.getValue().value().length;
                yield new Out().writeLong(map.size()).writeLong(bytes).toByteArray();
            }
            default -> throw new IllegalArgumentException("Unknown CP map query " + type);
        };
    }

    @Override
    public Supplier<byte[]> captureSnapshot() {
        // Keys, entries and answers are replaced, never modified. Copy the ordered indexes
        // without copying the (potentially large) arrays they refer to.
        CpMapStateMachine frozen = new CpMapStateMachine();
        maps.forEach((name, map) -> frozen.maps.put(name, new TreeMap<>(map)));
        frozen.done.putAll(done);
        frozen.forgottenUpTo = forgottenUpTo;
        return frozen::snapshot;
    }

    @Override
    public byte[] snapshot() {
        Out out = new Out().writeInt(SNAPSHOT_FORMAT).writeInt(maps.size());
        for (Map.Entry<String, TreeMap<Key, Entry>> m : maps.entrySet()) {
            out.writeString(m.getKey()).writeInt(m.getValue().size());
            for (Map.Entry<Key, Entry> e : m.getValue().entrySet()) {
                out.writeBytes(e.getKey().bytes())
                        .writeBytes(e.getValue().value())
                        .writeLong(e.getValue().version());
            }
        }
        out.writeLong(forgottenUpTo).writeInt(done.size());
        for (Map.Entry<String, Done> d : done.entrySet()) {
            out.writeString(d.getKey())
                    .writeLong(d.getValue().time())
                    .writeBytes(d.getValue().answer());
        }
        return out.toByteArray();
    }

    @Override
    public void restore(byte[] snapshot) {
        maps.clear();
        done.clear();
        doneBytes = 0;
        forgottenUpTo = Long.MIN_VALUE;
        if (snapshot.length == 0) {
            return;
        }
        In in = new In(snapshot);
        int format = in.readInt();
        if (format != SNAPSHOT_FORMAT) {
            throw new IllegalArgumentException("Unknown CP map snapshot format " + format);
        }
        int count = in.readInt();
        for (int i = 0; i < count; i++) {
            String name = in.readString();
            int size = in.readInt();
            TreeMap<Key, Entry> map = new TreeMap<>();
            for (int j = 0; j < size; j++) {
                Key key = new Key(in.readBytes());
                map.put(key, new Entry(in.readBytes(), in.readLong()));
            }
            maps.put(name, map);
        }
        forgottenUpTo = in.readLong();
        int answers = in.readInt();
        for (int i = 0; i < answers; i++) {
            String id = in.readString();
            Done d = new Done(in.readLong(), in.readBytes());
            done.put(id, d);
            doneBytes += bytes(id, d);
        }
    }
}
