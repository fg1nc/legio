package io.fginc.legio.internal.data;

import io.fginc.legio.internal.data.DataMessages.WriteReceipt;
import io.fginc.legio.internal.data.DataMessages.Writer;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The writes without a level that one copy of a partition knows were applied, so that an attempt
 * sent again after a lost answer is recognised and answered as the first one was, instead of
 * being applied a second time over a newer write.
 *
 * <p>A write is named by its {@link Writer} and the hybrid time its first attempt left: a writer
 * never gives two attempts the same time, and an attempt sent again carries the time of the one
 * whose answer was lost. A batch also names each key, since its primary may have run only part of
 * it. The primary records a write under the partition lock as it applies it, and each backup as it
 * takes the copy of it ({@link DataMessages.Backup}); a copy of the partition given to another
 * member carries the record along ({@link #export}, {@link #adopt}). A new primary therefore knows
 * the writes its predecessor applied and copied to it.
 *
 * <p>The record is bounded: at most {@link #CAPACITY} writes and {@link #MAX_KEY_BYTES} bytes of
 * batch keys, each kept {@code retention} at most (longer than a caller keeps sending an attempt
 * again). A forgotten write leaves a bound per writer: an attempt of that writer dated at or
 * before it, and not recorded, can no longer be told apart and is {@linkplain Lookup#UNKNOWN
 * unknown}. So is an attempt sent again that began before {@link #since}, the moment from which
 * this copy knows every write (a member back on the copies it kept on disk knows nothing of the
 * writes before its restart, until it takes the record of another copy).
 *
 * <p>Not thread-safe: guarded by the partition lock.
 */
final class WriteReceipts {

    /** Writes remembered at most. */
    static final int CAPACITY = 1_024;

    /** Bytes of batch keys remembered at most, besides those of the latest write. */
    static final int MAX_KEY_BYTES = 64 * 1024;

    /** Writers whose own bound is kept at most; past it, the oldest bounds merge into one for all. */
    static final int MAX_WRITERS = 256;

    /** Most bytes of keys kept for one write: past it the write keeps none, and its keys are unknown. */
    static final int MAX_WRITE_KEY_BYTES = 1024 * 1024;

    /** What a copy knows of an attempt. */
    sealed interface Lookup permits Applied, Unseen, Unknown {
        /** Never applied here, as far as this copy can tell: run it. */
        Lookup NEW = new Unseen();

        /** May have been applied, and this copy no longer knows: run nothing, answer that it is unknown. */
        Lookup UNKNOWN = new Unknown();
    }

    /** {@link Lookup#NEW}. */
    record Unseen() implements Lookup {}

    /** {@link Lookup#UNKNOWN}. */
    record Unknown() implements Lookup {}

    /** Applied already: answer {@code flag}, as the attempt that applied it did. */
    record Applied(boolean flag) implements Lookup {}

    /**
     * An attempt of a write without a level, as its primary sees it.
     *
     * @param sentAt when the attempt that names the write left: this one, or the one whose answer
     *               was lost
     * @param resent this attempt sends again a write that may have run
     */
    record Attempt(Writer writer, long sentAt, boolean resent) {
        /** The attempt of a request, {@code null} when the request names no writer. */
        static Attempt of(Writer writer, long sentAt, long resentSince) {
            if (writer == null) return null;
            boolean resent = resentSince != Long.MAX_VALUE;
            return new Attempt(writer, resent ? resentSince : sentAt, resent);
        }

        /** The receipt of this attempt, once applied with {@code flag}. */
        WriteReceipt receipt(boolean keyed, boolean flag) {
            return new WriteReceipt(writer, sentAt, keyed, flag);
        }
    }

    private record Id(Writer writer, long sentAt) {}

    /** One write: its flag, or for a batch the flag of each key it applied. */
    private static final class Entry {
        /** Null flags (also in keys) are tentative until the last chunk confirms the transfer. */
        Boolean flag;
        /** Keys of a batch; {@code null} for a single write. */
        Map<ByteBuffer, Boolean> keys;

        int keyBytes;
        /** Keys beyond the limit or an unconfirmed record from another copy: unseen keys are unknown. */
        boolean incomplete;

        long recordedAt;
    }

    private final long retentionMillis;
    private final LinkedHashMap<Id, Entry> writes = new LinkedHashMap<>();
    private int keyBytes;
    /** Per writer, the latest attempt forgotten. */
    private final LinkedHashMap<Writer, Long> forgotten = new LinkedHashMap<>();
    /** The latest attempt forgotten of the writers whose own bound was dropped. */
    private long fallback = Long.MIN_VALUE;

    private long since = Long.MIN_VALUE;

    /** @param retentionMillis how long a write is remembered at most */
    WriteReceipts(long retentionMillis) {
        this.retentionMillis = retentionMillis;
    }

    /**
     * What this copy knows of an attempt.
     *
     * @param key the key, for a batch; {@code null} for a single write
     */
    Lookup lookup(Attempt attempt, byte[] key) {
        Writer writer = attempt.writer();
        long sentAt = attempt.sentAt();
        Entry entry = writes.get(new Id(writer, sentAt));
        if (entry != null) {
            if (key == null) return entry.flag == null ? Lookup.UNKNOWN : new Applied(entry.flag);
            if (entry.keys == null) return Lookup.UNKNOWN;
            ByteBuffer named = ByteBuffer.wrap(key);
            if (!entry.keys.containsKey(named))
                return entry.incomplete ? Lookup.UNKNOWN : Lookup.NEW; // the batch stopped before this key
            Boolean flag = entry.keys.get(named);
            return flag == null ? Lookup.UNKNOWN : new Applied(flag);
        }
        if (sentAt <= fallback || sentAt <= forgotten.getOrDefault(writer, Long.MIN_VALUE)) {
            return Lookup.UNKNOWN;
        }
        return attempt.resent() && sentAt < since ? Lookup.UNKNOWN : Lookup.NEW;
    }

    /** Records a write this copy applied (or took the copy of), and forgets the oldest past the bounds. */
    void remember(WriteReceipt receipt, byte[] key, long now) {
        remember(receipt, key, now, true);
    }

    private void remember(WriteReceipt receipt, byte[] key, long now, boolean confirmed) {
        Id id = new Id(receipt.writer(), receipt.sentAt());
        Entry entry = writes.remove(id); // re-inserted last: the latest write is never the one forgotten
        if (entry == null) {
            entry = new Entry();
            if (receipt.keyed()) entry.keys = new HashMap<>();
        }
        entry.recordedAt = now;
        if (!receipt.keyed()) {
            if (confirmed && (entry.keys == null || (entry.incomplete && entry.keys.isEmpty()))) {
                entry.keys = null;
                entry.incomplete = false;
                entry.flag = receipt.flag();
            }
        } else if (entry.keys != null && key != null) {
            ByteBuffer named = ByteBuffer.wrap(key);
            boolean added = !entry.keys.containsKey(named);
            if (added || confirmed) entry.keys.put(named, confirmed ? receipt.flag() : null);
            if (added) {
                entry.keyBytes += key.length;
                keyBytes += key.length;
            }
            if (entry.keyBytes > MAX_WRITE_KEY_BYTES) {
                keyBytes -= entry.keyBytes;
                entry.keyBytes = 0;
                entry.keys.clear();
                entry.incomplete = true;
            }
        }
        writes.put(id, entry);
        trim(now, id);
    }

    /** Forgets the writes past their retention, then the oldest while past a bound, never {@code latest}. */
    private void trim(long now, Id latest) {
        Iterator<Map.Entry<Id, Entry>> oldest = writes.entrySet().iterator();
        while (oldest.hasNext()) {
            Map.Entry<Id, Entry> e = oldest.next();
            if (e.getKey().equals(latest)) break;
            boolean expired = now - e.getValue().recordedAt >= retentionMillis;
            boolean over = writes.size() > CAPACITY || keyBytes - latestKeyBytes(latest) > MAX_KEY_BYTES;
            if (!expired && !over) break;
            oldest.remove();
            keyBytes -= e.getValue().keyBytes;
            forget(e.getKey());
        }
    }

    private int latestKeyBytes(Id latest) {
        Entry entry = latest == null ? null : writes.get(latest);
        return entry == null ? 0 : entry.keyBytes;
    }

    private void forget(Id id) {
        forgotten.merge(id.writer(), id.sentAt(), Math::max);
        if (forgotten.size() > MAX_WRITERS) {
            Iterator<Map.Entry<Writer, Long>> first = forgotten.entrySet().iterator();
            fallback = Math.max(fallback, first.next().getValue());
            first.remove();
        }
    }

    /** Forgets the writes past their retention; the partition lock is held. */
    void expire(long now) {
        trim(now, null);
    }

    /** From now on, absence proves nothing about the attempts sent again that began before {@code hybridTime}. */
    void knownSince(long hybridTime) {
        since = Math.max(since, hybridTime);
    }

    /** Writes remembered; for tests and statistics. */
    int size() {
        return writes.size();
    }

    /** This record, to pass with a copy of the partition. */
    byte[] export() {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeLong(since);
            out.writeLong(fallback);
            out.writeInt(forgotten.size());
            for (var e : forgotten.entrySet()) {
                e.getKey().write(out);
                out.writeLong(e.getValue());
            }
            out.writeInt(writes.size());
            for (var e : writes.entrySet()) {
                Entry entry = e.getValue();
                e.getKey().writer().write(out);
                out.writeLong(e.getKey().sentAt());
                // Forward an interrupted transfer conservatively in the existing unknown format.
                // A batch with even one tentative key must not make that key look new downstream.
                if (entry.incomplete || (entry.keys == null ? entry.flag == null : entry.keys.containsValue(null))) {
                    out.writeByte(2);
                } else if (entry.keys == null) {
                    out.writeByte(0);
                    out.writeBoolean(entry.flag);
                } else {
                    out.writeByte(1);
                    out.writeInt(entry.keys.size());
                    for (var k : entry.keys.entrySet()) {
                        ByteBuffer key = k.getKey();
                        byte[] b = new byte[key.remaining()];
                        key.duplicate().get(b);
                        Wire.writeBytes(out, b);
                        out.writeBoolean(k.getValue());
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    /**
     * Adds the record of another copy, exported by {@link #export}: this copy knows what either
     * knew, the writes it adds count as recorded {@code now}.
     */
    void adopt(byte[] exported, long now, boolean complete) throws IOException {
        boolean fresh =
                writes.isEmpty() && forgotten.isEmpty() && fallback == Long.MIN_VALUE && since == Long.MIN_VALUE;
        DataInput in = new BoundedInput(exported);
        long otherSince = in.readLong();
        long otherFallback = in.readLong();
        int writers = BoundedInput.count(in, Long.BYTES + 2);
        for (int i = 0; i < writers; i++) {
            Writer writer = Writer.read(in);
            long through = in.readLong();
            forgotten.merge(writer, through, Math::max);
        }
        int count = BoundedInput.count(in, 2 + 2 * Long.BYTES + 1);
        for (int i = 0; i < count; i++) {
            Writer writer = Writer.read(in);
            long sentAt = in.readLong();
            byte kind = in.readByte();
            switch (kind) {
                case 0 -> remember(new WriteReceipt(writer, sentAt, false, in.readBoolean()), null, now, complete);
                case 1 -> {
                    int keys = BoundedInput.count(in, Integer.BYTES + 1);
                    if (keys == 0) remember(new WriteReceipt(writer, sentAt, true, false), null, now, complete);
                    for (int k = 0; k < keys; k++) {
                        byte[] key = Wire.readBytes(in);
                        remember(new WriteReceipt(writer, sentAt, true, in.readBoolean()), key, now, complete);
                    }
                }
                case 2 -> incomplete(new Id(writer, sentAt), now);
                default -> throw new IOException("Unknown kind of write receipt " + kind);
            }
        }
        while (forgotten.size() > MAX_WRITERS) {
            Iterator<Map.Entry<Writer, Long>> first = forgotten.entrySet().iterator();
            fallback = Math.max(fallback, first.next().getValue());
            first.remove();
        }
        fallback = Math.max(fallback, otherFallback);
        // Together two copies of the partition know every write since the earlier of their two
        // moments. A copy that never recorded anything has nothing of its own to add.
        if (fresh) since = otherSince;
        else if (complete) since = Math.min(since, otherSince);
    }

    /** An unknown record cannot invalidate a receipt proved by another copy. */
    private void incomplete(Id id, long now) {
        Entry entry = writes.remove(id);
        if (entry == null) {
            entry = new Entry();
            entry.keys = new HashMap<>();
        }
        if (entry.keys != null) entry.incomplete = true;
        entry.recordedAt = now;
        writes.put(id, entry);
        trim(now, id);
    }
}
