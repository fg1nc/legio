package io.fginc.legio.raft;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.StateMachine;
import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;

/// One conditional update changes the opaque record and its active index together. A null value erases both.
/// Application plans and user CP transactions never enter this group.
public final class RegistryMachine implements StateMachine {
    static final byte UPDATE = 10, RETRY = 11, READ = 12, KEYS = 13;
    static final byte APPLIED = 1, CONFLICT = 2, UNKNOWN = 3;
    private static final int FORMAT = 0x4c475201;
    private static final int MAX_RESULTS = 10_000;
    private static final long RETENTION = 5 * 60_000L;

    private record Entry(byte[] value, boolean active) {}

    private record Result(long time, byte status) {}

    private record Update(boolean retry, String operation, String service, String id, byte[] expected, Entry next) {}

    private final Map<String, TreeMap<String, Entry>> records = new TreeMap<>();
    private final Map<String, TreeSet<String>> active = new TreeMap<>();
    private final LinkedHashMap<String, Result> results = new LinkedHashMap<>();
    private long evicted = Long.MIN_VALUE;

    private static Update decode(byte[] command) {
        return Codec.decodeExact(command, in -> {
            byte type = in.readByte();
            if (type != UPDATE && type != RETRY) throw new IOException("Unknown registry command");
            String operation = in.readUTF();
            if (operation.isEmpty() || operation.length() > 128) throw new IOException("Invalid operation id");
            return new Update(
                    type == RETRY,
                    operation,
                    in.readUTF(),
                    in.readUTF(),
                    Fields.readBytes(in),
                    new Entry(Fields.readBytes(in), in.readBoolean()));
        });
    }

    @Override
    public void check(byte[] command) {
        decode(command);
    }

    @Override
    public byte[] apply(long index, long time, byte[] command) {
        Update update = decode(command);
        while (!results.isEmpty() && results.firstEntry().getValue().time() < time - RETENTION)
            results.pollFirstEntry();
        Result known = results.get(update.operation());
        if (known != null) return new byte[] {known.status()};
        // A recently evicted reply could have acknowledged this very operation.
        if (update.retry() && evicted >= time - RETENTION) return new byte[] {UNKNOWN};
        Entry current = records.getOrDefault(update.service(), new TreeMap<>()).get(update.id());
        boolean matches = Arrays.equals(current == null ? null : current.value(), update.expected());
        if (matches) put(update.service(), update.id(), update.next());
        byte status = matches ? APPLIED : CONFLICT;
        results.put(update.operation(), new Result(time, status));
        if (results.size() > MAX_RESULTS)
            evicted = results.pollFirstEntry().getValue().time();
        return new byte[] {status};
    }

    private void put(String service, String id, Entry entry) {
        var entries = records.computeIfAbsent(service, ignored -> new TreeMap<>());
        if (entry.value() == null) entries.remove(id);
        else entries.put(id, entry);
        var index = active.computeIfAbsent(service, ignored -> new TreeSet<>());
        if (entry.value() != null && entry.active()) index.add(id);
        else index.remove(id);
    }

    @Override
    public byte[] query(byte[] query) {
        return Codec.decodeExact(query, in -> {
            byte type = in.readByte();
            String service = in.readUTF();
            var entries = records.getOrDefault(service, new TreeMap<>());
            if (type == READ) {
                Entry record = entries.get(in.readUTF());
                return Codec.encode(out -> Fields.writeBytes(out, record == null ? null : record.value()));
            }
            if (type != KEYS) throw new IOException("Unknown registry query");
            var ids = in.readBoolean() ? active.getOrDefault(service, new TreeSet<>()) : entries.keySet();
            return Codec.encode(out -> {
                out.writeInt(ids.size());
                for (String id : ids) out.writeUTF(id);
            });
        });
    }

    @Override
    public Supplier<byte[]> captureSnapshot() {
        var frozen = new TreeMap<String, TreeMap<String, Entry>>();
        records.forEach((service, entries) -> frozen.put(service, new TreeMap<>(entries)));
        var replies = new LinkedHashMap<>(results);
        long forgotten = evicted;
        return () -> Codec.encode(out -> {
            out.writeInt(FORMAT);
            out.writeInt(frozen.size());
            for (var namespace : frozen.entrySet()) {
                out.writeUTF(namespace.getKey());
                out.writeInt(namespace.getValue().size());
                for (var record : namespace.getValue().entrySet()) {
                    out.writeUTF(record.getKey());
                    Fields.writeBytes(out, record.getValue().value());
                    out.writeBoolean(record.getValue().active());
                }
            }
            out.writeLong(forgotten);
            out.writeInt(replies.size());
            for (var reply : replies.entrySet()) {
                out.writeUTF(reply.getKey());
                out.writeLong(reply.getValue().time());
                out.writeByte(reply.getValue().status());
            }
        });
    }

    @Override
    public void restore(byte[] snapshot) {
        Codec.decodeExact(snapshot, in -> {
            if (in.readInt() != FORMAT) throw new IOException("Unsupported registry snapshot");
            records.clear();
            active.clear();
            results.clear();
            for (int i = BoundedInput.count(in, 6); i > 0; i--) {
                String service = in.readUTF();
                for (int j = BoundedInput.count(in, 7); j > 0; j--) {
                    put(
                            service,
                            in.readUTF(),
                            new Entry(Objects.requireNonNull(Fields.readBytes(in)), in.readBoolean()));
                }
            }
            evicted = in.readLong();
            int count = BoundedInput.count(in, 11);
            if (count > MAX_RESULTS) throw new IOException("Too many registry results");
            for (int i = 0; i < count; i++) results.put(in.readUTF(), new Result(in.readLong(), in.readByte()));
            return null;
        });
    }
}
