package io.fginc.legio.raft;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.JournalDisk;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * The Raft state of one group in a directory of the member's disk:
 *
 * <ul>
 *   <li>{@code vote}: the current term and vote, replaced whole (written aside, synced, renamed);</li>
 *   <li>{@code snapshot}: the last snapshot, replaced the same way;</li>
 *   <li>{@code log}: the entries after the snapshot, appended and synced, with records that cut
 *       the log at an index; rewritten whole at each snapshot and at each start.</li>
 * </ul>
 *
 * <p>Every record carries its length and a CRC-32. {@link #load} tells an interrupted write from a
 * damaged disk:
 *
 * <ul>
 *   <li>the last record of the log may be torn: a power loss during an append, which was never
 *       acknowledged since {@link #append} returns only after the sync. It is dropped: its header or
 *       payload stops at the end of the file, its CRC fails while it ends exactly there, or only
 *       zeros follow the last whole record;</li>
 *   <li>anything else that does not read back is damage, which {@link #load} refuses with an {@link
 *       IOException} naming the file and the offset: a record that fails its CRC with data after
 *       it, a gap in the indexes, a {@code vote} or {@code snapshot} file that does not read whole
 *       (they are replaced by renaming a synced file, so they are never torn). Dropping such a
 *       record would silently lose acknowledged entries, or a vote.</li>
 * </ul>
 *
 * <p>{@link #saveSnapshot} replaces the snapshot, then rewrites the log; a crash in between leaves
 * the old log next to the new snapshot. {@link #load} keeps the log's entries after the snapshot
 * only when the log continues it: when the log holds the snapshot's index, the entry there must be
 * of the snapshot's term, otherwise the log came before a snapshot that replaced it and is dropped.
 * A damaged length field that points past the end of the log cannot be told from a torn header: it
 * is taken for one.
 */
final class DiskRaftStorage implements RaftStorage {

    private static final System.Logger LOGGER = System.getLogger(DiskRaftStorage.class.getName());

    private static final String VOTE = "vote";
    private static final String SNAPSHOT = "snapshot";
    private static final String LOG = "log";
    private static final String TEMP = ".tmp";

    // Bound the temporary native buffer used by FileChannel for a heap buffer.
    private static final int WRITE_BYTES = 1024 * 1024;

    private static final byte ENTRY = 1;
    private static final byte TRUNCATE = 2;

    private final JournalDisk disk;
    private final Path dir;
    private JournalDisk.AppendFile log;

    DiskRaftStorage(JournalDisk disk, Path dir) {
        this.disk = disk;
        this.dir = dir;
    }

    @Override
    public synchronized State load() throws IOException {
        boolean created = !disk.isDirectory(dir);
        disk.createDirectories(dir);
        if (created && dir.getParent() != null) {
            disk.syncDirectory(dir.getParent());
        }
        disk.delete(dir.resolve(VOTE + TEMP));
        disk.delete(dir.resolve(SNAPSHOT + TEMP));
        disk.delete(dir.resolve(LOG + TEMP));
        long term = 0;
        String votedFor = null;
        byte[] vote = readSingle(dir.resolve(VOTE));
        if (vote != null) {
            DataInputStream in = new BoundedInput(vote);
            term = in.readLong();
            votedFor = in.readBoolean() ? in.readUTF() : null;
        }
        Snapshot snapshot = null;
        byte[] snap = readSingle(dir.resolve(SNAPSHOT));
        if (snap != null) {
            DataInputStream in = new BoundedInput(snap);
            long index = in.readLong();
            long snapTerm = in.readLong();
            long time = in.readLong();
            List<Peer> peers = Peer.readAll(in);
            byte[] data = new byte[BoundedInput.count(in, 1)];
            in.readFully(data);
            snapshot = new Snapshot(index, snapTerm, time, peers, data);
        }
        List<LogEntry> entries = readLog(snapshot);
        long base = snapshot == null ? 0 : snapshot.index();
        rewriteLog(base + 1, entries);
        return new State(term, votedFor, snapshot, List.copyOf(entries));
    }

    /** The entries of the log after {@code snapshot}; none when the log does not continue it. */
    private List<LogEntry> readLog(Snapshot snapshot) throws IOException {
        Path file = dir.resolve(LOG);
        long base = snapshot == null ? 0 : snapshot.index();
        List<LogEntry> entries = new ArrayList<>();
        // the term of the entry the log holds at the snapshot's index; -1: none
        long baseTerm = -1;
        long last = -1;
        for (byte[] record : readAll(file, true)) {
            DataInputStream in = new BoundedInput(record);
            byte type = in.readByte();
            long index = in.readLong();
            if (type == TRUNCATE) {
                int keep = (int) Math.max(0, Math.min(entries.size(), index - base - 1));
                entries.subList(keep, entries.size()).clear();
                if (index <= base) {
                    baseTerm = -1;
                }
                last = index - 1;
            } else if (type == ENTRY) {
                LogEntry entry = LogEntry.read(in);
                if (last >= 0 && index != last + 1) {
                    throw new IOException("Damaged Raft log " + file + ": entry " + index + " follows " + last);
                }
                last = index;
                if (index == base) {
                    baseTerm = entry.term();
                } else if (index > base) {
                    if (index != base + entries.size() + 1) {
                        throw new IOException("Damaged Raft log " + file + ": entry " + index
                                + " after the snapshot of " + base + " and " + entries.size() + " entries");
                    }
                    entries.add(entry);
                }
            } else {
                throw new IOException("Damaged Raft log " + file + ": unknown record " + type);
            }
        }
        if (snapshot != null && baseTerm >= 0 && baseTerm != snapshot.term()) {
            LOGGER.log(
                    System.Logger.Level.INFO,
                    () -> "Raft log " + file + " predates the snapshot of index " + base + ": its " + entries.size()
                            + " later entries are dropped");
            entries.clear();
        }
        return entries;
    }

    @Override
    public synchronized void saveVote(long term, String votedFor) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeLong(term);
        out.writeBoolean(votedFor != null);
        if (votedFor != null) {
            out.writeUTF(votedFor);
        }
        replace(VOTE, bytes.toByteArray(), new byte[0]);
    }

    @Override
    public synchronized void append(long firstIndex, List<LogEntry> entries) throws IOException {
        if (entries.isEmpty()) {
            return;
        }
        ByteBuffer[] records = new ByteBuffer[entries.size()];
        for (int i = 0; i < entries.size(); i++) {
            ByteArrayOutputStream bytes =
                    new ByteArrayOutputStream(entries.get(i).size() + 16);
            DataOutputStream out = new DataOutputStream(bytes);
            out.writeByte(ENTRY);
            out.writeLong(firstIndex + i);
            LogEntry.write(out, entries.get(i));
            records[i] = frame(bytes.toByteArray());
        }
        log.append(records);
        log.force();
    }

    @Override
    public synchronized void truncate(long index) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(TRUNCATE);
        out.writeLong(index);
        log.append(frame(bytes.toByteArray()));
        log.force();
    }

    @Override
    public synchronized void saveSnapshot(Snapshot snapshot, List<LogEntry> kept) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeLong(snapshot.index());
        out.writeLong(snapshot.term());
        out.writeLong(snapshot.time());
        Peer.writeAll(out, snapshot.peers());
        out.writeInt(snapshot.data().length);
        replace(SNAPSHOT, bytes.toByteArray(), snapshot.data());
        rewriteLog(snapshot.index() + 1, kept);
    }

    @Override
    public synchronized void close() {
        if (log != null) {
            try {
                log.close();
            } catch (IOException ignored) {
                // what was acknowledged is already synced
            }
            log = null;
        }
    }

    /** Writes the log anew with {@code entries} from {@code firstIndex}, then appends after them. */
    private void rewriteLog(long firstIndex, List<LogEntry> entries) throws IOException {
        close();
        Path temp = dir.resolve(LOG + TEMP);
        try (JournalDisk.AppendFile file = disk.create(temp)) {
            List<ByteBuffer> records = new ArrayList<>();
            for (int i = 0; i < entries.size(); i++) {
                ByteArrayOutputStream bytes =
                        new ByteArrayOutputStream(entries.get(i).size() + 16);
                DataOutputStream out = new DataOutputStream(bytes);
                out.writeByte(ENTRY);
                out.writeLong(firstIndex + i);
                LogEntry.write(out, entries.get(i));
                records.add(frame(bytes.toByteArray()));
            }
            if (!records.isEmpty()) {
                file.append(records.toArray(ByteBuffer[]::new));
            }
            file.force();
        }
        disk.move(temp, dir.resolve(LOG));
        disk.syncDirectory(dir);
        log = disk.append(dir.resolve(LOG));
    }

    /** One record, as in {@link #frame}, without collecting the snapshot into another array. */
    private void replace(String name, byte[] prefix, byte[] data) throws IOException {
        // The reader must still be able to load the complete record into one array.
        if (data.length > Integer.MAX_VALUE - 16 - 8 - prefix.length) {
            throw new IOException("Raft " + name + " too large for a single record");
        }
        CRC32 crc = new CRC32();
        crc.update(prefix);
        crc.update(data);
        ByteBuffer header = ByteBuffer.allocate(8 + prefix.length);
        header.putInt(prefix.length + data.length)
                .putInt((int) crc.getValue())
                .put(prefix)
                .flip();
        Path temp = dir.resolve(name + TEMP);
        try (JournalDisk.AppendFile file = disk.create(temp)) {
            file.append(header);
            for (int offset = 0; offset < data.length; ) {
                int length = Math.min(WRITE_BYTES, data.length - offset);
                file.append(ByteBuffer.wrap(data, offset, length));
                offset += length;
            }
            file.force();
        }
        disk.move(temp, dir.resolve(name));
        disk.syncDirectory(dir);
    }

    private static ByteBuffer frame(byte[] payload) {
        CRC32 crc = new CRC32();
        crc.update(payload);
        ByteBuffer buffer = ByteBuffer.allocate(8 + payload.length);
        buffer.putInt(payload.length).putInt((int) crc.getValue()).put(payload).flip();
        return buffer;
    }

    /** The single record of {@code file}; null when it does not exist. */
    private byte[] readSingle(Path file) throws IOException {
        List<byte[]> records = readAll(file, false);
        if (records.size() > 1) {
            throw new IOException("Damaged Raft state " + file + ": " + records.size() + " records instead of one");
        }
        if (disk.exists(file) && records.isEmpty()) {
            throw new IOException("Damaged Raft state " + file + ": empty");
        }
        return records.isEmpty() ? null : records.getFirst();
    }

    /**
     * The records of {@code file}. With {@code tornTail}, a last record cut by an interrupted append
     * is dropped; any other damage throws.
     */
    private List<byte[]> readAll(Path file, boolean tornTail) throws IOException {
        List<byte[]> records = new ArrayList<>();
        if (!disk.exists(file)) {
            return records;
        }
        byte[] bytes;
        try (InputStream in = disk.read(file)) {
            bytes = in.readAllBytes();
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        while (buffer.hasRemaining()) {
            int at = buffer.position();
            String damage = null;
            boolean torn = false;
            if (zeros(bytes, at)) {
                torn = true;
                damage = "zeros after the last record";
            } else if (buffer.remaining() < 8) {
                torn = true;
                damage = "a header cut by the end of the file";
            } else {
                int length = buffer.getInt();
                int expected = buffer.getInt();
                if (length <= 0) {
                    damage = "a record of length " + length;
                } else if (length > buffer.remaining()) {
                    torn = true;
                    damage = "a record of " + length + " bytes cut by the end of the file";
                } else {
                    byte[] payload = new byte[length];
                    buffer.get(payload);
                    CRC32 crc = new CRC32();
                    crc.update(payload);
                    if ((int) crc.getValue() == expected) {
                        records.add(payload);
                        continue;
                    }
                    torn = !buffer.hasRemaining();
                    damage = "a record whose CRC does not match";
                }
            }
            if (torn && tornTail) {
                String why = damage;
                LOGGER.log(
                        System.Logger.Level.INFO,
                        () -> "Raft log " + file + " ends with " + why + " at offset " + at
                                + ": an interrupted append, dropped");
                break;
            }
            throw new IOException("Damaged Raft " + (tornTail ? "log " : "state ") + file + ": " + damage
                    + " at offset " + at + " of " + bytes.length + " bytes");
        }
        return records;
    }

    private static boolean zeros(byte[] bytes, int from) {
        for (int i = from; i < bytes.length; i++) {
            if (bytes[i] != 0) {
                return false;
            }
        }
        return true;
    }
}
