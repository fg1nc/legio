package io.fginc.legio.persistence;

import io.fginc.legio.persistence.JournalRecords.Change;
import io.fginc.legio.persistence.JournalRecords.Clean;
import io.fginc.legio.persistence.JournalRecords.Damaged;
import io.fginc.legio.persistence.JournalRecords.DropMap;
import io.fginc.legio.persistence.JournalRecords.End;
import io.fginc.legio.persistence.JournalRecords.Forget;
import io.fginc.legio.persistence.JournalRecords.Put;
import io.fginc.legio.persistence.JournalRecords.Read;
import io.fginc.legio.persistence.JournalRecords.Record;
import io.fginc.legio.persistence.JournalRecords.Torn;
import io.fginc.legio.spi.EntryAccess;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StorageDisk;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

/**
 * A {@link PartitionStore} that keeps the entries of the persistent maps on disk, so that a node
 * restarted on the same directory finds them again ({@link #recover}). Other maps pass through to
 * the store it wraps, untouched.
 *
 * <p><b>Journal.</b> Each partition has its own directory, {@code <dir>/<partition>/}. Every change
 * of a persistent map (write, removal marker, entry forgotten, map dropped) is appended to the
 * partition's journal, {@code log-<generation>}, <em>before</em> the wrapped store applies it: the
 * journal replays into exactly the entries the copy held, expiries, evictions and purges included.
 * A record carries the stored bytes (sealed bytes for an encrypted map: never anything else), the
 * timestamp, the writer and the expiry, and its own CRC-32C.
 *
 * <p><b>Durability</b> ({@link Sync}): {@code ALWAYS} returns from a change once its record is on
 * the disk; {@code INTERVAL} hands the record to the operating system at once and syncs every
 * interval ({@link #syncDirty}); {@code NONE} leaves syncing to the operating system. A batch of
 * changes ({@link #inBatch}: a migrated copy, an expiry sweep) is synced once, at its end. A killed
 * process loses nothing that was applied, its records being in the operating system's hands,
 * except with {@code INTERVAL} the changes of a partition made while its journal was being synced:
 * they wait in memory meanwhile, so as not to stall behind the sync, and are written when it ends.
 *
 * <p><b>Shared syncs.</b> With {@code ALWAYS}, the changes of a group ({@link #inGroup}: a write, a {@code putAll},
 * the copy of one on a backup) go to the journal and to the wrapped store under the lock of the partition; the sync
 * runs without it, in a background task. The groups that end during a sync share the next one. Every record before
 * the one a group waits for is synced with it, so that a power loss keeps a prefix of the changes. A change made
 * outside a group, and a journal that closes, sync what the groups still wait for.
 *
 * <p><b>Failed sync.</b> After a sync fails, the operating system may have dropped what it held of
 * the journals, and a later sync may succeed without writing it: every later change of a persistent
 * map is refused until the node restarts ({@link #failure}). With {@code ALWAYS} the records written
 * since the last successful sync were never confirmed to their callers: a {@code doubt-<generation>} marker
 * says where the journal stops being trusted, and the recovery replays it up to there only.
 *
 * <p><b>Snapshots.</b> When the journals of a partition outgrow both the configured size and its
 * last snapshot, the current journal is closed, the next one opened, and the entries copied (under
 * the partition lock, as every call here); a background task writes them to
 * {@code snapshot-<generation>.tmp}, syncs it, renames it {@code snapshot-<generation>}, syncs the
 * directory, and only then deletes the journals and snapshots it covers. A crash at any step
 * leaves either the previous snapshot with its journals, or the new one. After a snapshot fails (a
 * disk too full for it, say), the partition's next one waits a second, then twice as long after each
 * further failure, up to a minute: the journals go on growing meanwhile, one per attempt.
 *
 * <p><b>Recovery.</b> {@link #recover} loads, for each partition, the newest snapshot that reads
 * back whole (every record checked, the closing record present), then replays the journals after
 * it in order. A journal that ends inside a record (a write the crash cut short) ends there and
 * the next journal follows. A record that fails its checks stops the replay of the partition.
 * The store tries to move the affected journals to {@code <dir>/corrupt/}, falling back to deletion.
 * The partition keeps the consistent state read so far (written again as a snapshot) and is
 * reported damaged. A partition whose history cannot be read from a snapshot onwards is not
 * loaded at all: no damaged or partial value is ever served, the other copies give it back.
 *
 * <p><b>Copies set aside.</b> {@link #setAside} moves the partitions, as they are, to a new directory under
 * {@code <dir>/set-aside/}, which only an operator deletes. It is laid out as {@code <dir>}, without a
 * baseline: a member started alone on it serves these copies.
 *
 * <p>Thread-safety follows the {@link PartitionStore} contract: one call per partition at a time.
 * The background snapshots and {@link #syncDirty} run beside them.
 */
final class DurablePartitionStore implements MapJournal {

    private static final long REFUSAL_LOG_MILLIS = Duration.ofMinutes(1).toMillis();
    private static final System.Logger LOG = System.getLogger(MapJournal.class.getName());

    private static final String LOCK_FILE = "persistence.lock";
    private static final String ALIVE_FILE = "alive";
    private static final String BASELINE_FILE = "baseline";
    private static final String CORRUPT_DIR = "corrupt";
    private static final String ASIDE_DIR = "set-aside";
    /** Names a directory of {@link #ASIDE_DIR} after the time it was made. */
    private static final DateTimeFormatter ASIDE_NAME =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'", Locale.ROOT).withZone(ZoneOffset.UTC);

    private static final String LOG_PREFIX = "log-";
    private static final String SNAPSHOT_PREFIX = "snapshot-";
    private static final String TEMP_SUFFIX = ".tmp";
    private static final String DROPPED_SUFFIX = ".dropped";
    private static final String DOUBT_PREFIX = "doubt-";
    /** Snapshots are written in chunks of this size. */
    private static final int CHUNK = 1 << 20;
    /** Most snapshots written at once: each holds a copy of its partition and writes it out. */
    static final int MAX_SNAPSHOTS = 2;
    /** Wait before the next snapshot of a partition after its first failure; doubles at each failure. */
    static final long SNAPSHOT_RETRY_MILLIS = Duration.ofSeconds(1).toMillis();
    /** Longest wait between two snapshot attempts of a partition that keep failing. */
    static final long SNAPSHOT_RETRY_MAX_MILLIS = Duration.ofMinutes(1).toMillis();
    /** A buffer of held records larger than this is not kept for the next sync. */
    private static final int PENDING_KEPT = 1 << 20;

    /** One partition's files. Guarded by itself. */
    private static final class Part {
        final int id;
        final Path dir;
        /** Open journal; {@code null} until the next change creates one. */
        StorageDisk.AppendFile log;
        /** Generation of the open journal, or of the newest file when none is open. */
        long generation;
        /** Bytes in the journals that the newest snapshot does not cover. */
        long logBytes;

        long snapshotBytes;
        /** A snapshot is being written. */
        boolean snapshotting;
        /** No snapshot starts before this time, after a failed one; 0 when the last did not fail. */
        long snapshotRetryAt;
        /** Wait applied after the last failed snapshot; 0 when the last did not fail. */
        long snapshotRetryMillis;
        /** Grows each time the partition's files are dropped. */
        int incarnation;
        /** Changes appended since the last sync. */
        boolean dirty;
        /** A journal created since the last sync of the partition's directory. */
        boolean dirPending;
        /** Nesting depth of {@link #inBatch}. */
        int batch;
        /** A sync failed inside the batch: what it covered is not kept, and the end of the batch says so. */
        boolean batchLost;
        /** Bytes of the open journal, its header included. */
        long logLength;
        /** Bytes of the open journal known to be on the disk: up to its last successful sync. */
        long forcedLength;
        /**
         * {@link #syncDirty} is syncing the open journal: changes wait in {@link #pending} rather than
         * stall behind the sync, and are written as soon as it ends.
         */
        boolean forcing;
        /** Changes appended since the store opened; counts them for {@link #forced}. */
        long appended;
        /** With {@code ALWAYS}, how many of the first {@link #appended} changes are on the disk. */
        long forced;
        /** With {@code ALWAYS}, a sync failed: the changes after {@link #forced} never reach the disk. */
        boolean lost;
        /** In a group: its changes are synced after it. */
        boolean grouped;
        /** The last change, as {@link #appended} counts them, of each entry a group changed after {@link #forced}; in order. */
        final LinkedHashMap<EntryId, Long> unsynced = new LinkedHashMap<>();
        /** A task runs {@link #shareSyncs} for the partition. */
        boolean sharing;
        /** What the groups that the shared sync under way covers wait for; {@code null} when none runs. */
        CompletableFuture<Void> syncing;
        /** The last change that {@link #syncing} covers. */
        long syncingTo;
        /** What the groups of the next shared sync wait for; {@code null} while there is none. */
        CompletableFuture<Void> nextSync;
        /** Records appended while {@link #forcing}, not yet written to the journal. */
        byte[] pending = new byte[0];

        int pendingLength;

        void hold(ByteBuffer record) {
            int n = record.remaining();
            if (pendingLength + n > pending.length) {
                pending = java.util.Arrays.copyOf(
                        pending, Math.max(pendingLength + n, Math.max(4_096, pending.length * 2)));
            }
            record.get(pending, pendingLength, n);
            pendingLength += n;
        }

        /** Writes the held records to the open journal; caller holds the part. */
        void writePending() throws IOException {
            if (pendingLength == 0) {
                return;
            }
            ByteBuffer held = ByteBuffer.wrap(pending, 0, pendingLength);
            pendingLength = 0;
            if (pending.length > PENDING_KEPT) {
                pending = new byte[0];
            }
            if (log != null) {
                log.append(held);
            }
        }

        Part(int id, Path dir) {
            this.id = id;
            this.dir = dir;
        }
    }

    /** An entry of a partition. */
    private record EntryId(String map, ByteBuffer key) {
        /** The entry a record changes; {@code null} for a whole map. */
        static EntryId of(Change change) {
            return switch (change) {
                case Put put -> new EntryId(put.map(), ByteBuffer.wrap(put.key()));
                case Forget forget -> new EntryId(forget.map(), ByteBuffer.wrap(forget.key()));
                case DropMap drop -> null;
                case End end -> null;
            };
        }
    }

    private final PartitionStore entries;
    private final StorageDisk disk;
    private final Path root;
    private final Sync sync;
    private final long logThreshold;
    private final Kept kept;
    private final Map<String, Boolean> persistentCache = new ConcurrentHashMap<>();
    private final Consumer<Runnable> background;
    private final java.util.function.LongSupplier millis;
    private final Part[] parts;
    private final AutoCloseable lock;
    private volatile boolean closed;
    /** A partition directory created since the last sync of the root. */
    private volatile boolean rootPending;

    private final AtomicLong records = new AtomicLong();
    private final AtomicLong appended = new AtomicLong();
    private final AtomicLong syncs = new AtomicLong();
    private final AtomicLong syncNanos = new AtomicLong();
    private final AtomicLong maxSyncNanos = new AtomicLong();
    private final AtomicLong snapshots = new AtomicLong();
    private final AtomicLong lastSnapshotAt = new AtomicLong();
    /** Snapshots being written by the background tasks. */
    private final java.util.concurrent.atomic.AtomicInteger snapshotsRunning =
            new java.util.concurrent.atomic.AtomicInteger();
    /** One {@link #syncDirty} at a time. */
    private final Object syncing = new Object();
    /** Why the journals are no longer trusted; {@code null} while they are. */
    private volatile String failure;

    private final AtomicLong lastRefusalLog = new AtomicLong();

    private DurablePartitionStore(
            PartitionStore entries,
            StorageDisk disk,
            Settings settings,
            int partitionCount,
            Kept kept,
            Consumer<Runnable> background,
            java.util.function.LongSupplier millis,
            AutoCloseable lock) {
        this.entries = entries;
        this.disk = disk;
        this.root = settings.directory();
        this.sync = settings.sync();
        this.logThreshold = settings.logBytes();
        this.kept = kept;
        this.background = background;
        this.millis = millis;
        this.lock = lock;
        this.parts = new Part[partitionCount];
        for (int p = 0; p < partitionCount; p++) {
            parts[p] = new Part(p, root.resolve(Integer.toString(p)));
        }
    }

    /**
     * Opens the store on {@code settings.directory()}, created if missing, and locks it. Call
     * {@link #recover} next, before any other method.
     *
     * @param entries    the store that holds the entries in memory
     * @param kept       what is kept on disk
     * @param background runs the writing of snapshots, one task at a time or several
     * @param millis     the wall clock, to date the snapshots
     * @throws IOException when the directory cannot be used, or another node holds it
     */
    public static DurablePartitionStore open(
            PartitionStore entries,
            StorageDisk disk,
            Settings settings,
            int partitionCount,
            Kept kept,
            Consumer<Runnable> background,
            java.util.function.LongSupplier millis)
            throws IOException {
        List<Path> missing = new ArrayList<>();
        for (Path d = settings.directory().toAbsolutePath(); d != null && !disk.isDirectory(d); d = d.getParent()) {
            missing.add(d);
        }
        disk.createDirectories(settings.directory());
        for (Path created : missing) {
            if (created.getParent() != null) {
                disk.syncDirectory(created.getParent()); // in every mode: the snapshots go under it
            }
        }
        AutoCloseable lock;
        try {
            lock = disk.lock(settings.directory().resolve(LOCK_FILE));
        } catch (IOException e) {
            throw new IOException("Directory " + settings.directory() + " is in use by another Legio node", e);
        }
        return new DurablePartitionStore(entries, disk, settings, partitionCount, kept, background, millis, lock);
    }

    /** The directory of the journals and snapshots. */
    public Path directory() {
        return root;
    }

    /** Whether the entries of {@code map} are kept on disk. */
    private boolean persistent(String map) {
        return persistentCache.computeIfAbsent(map, kept::map);
    }

    /** Whether this entry is kept on disk. */
    private boolean persistent(String map, byte[] key) {
        return persistent(map) && kept.entry(map, key);
    }

    // --- recovery -----------------------------------------------------------------------------

    /**
     * Loads what the previous runs left on disk into the wrapped store, which must be empty, and
     * removes what interrupted operations left (temporary files, half-dropped partitions). Entries
     * of maps no longer persistent are skipped.
     */
    public Recovery recover() throws IOException {
        for (Path child : disk.list(root)) {
            String name = child.getFileName().toString();
            if (name.endsWith(DROPPED_SUFFIX)) {
                disk.deleteTree(child);
            }
        }
        for (Path aside : disk.list(root.resolve(ASIDE_DIR))) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Persistent maps set aside by an earlier start are still in " + aside
                            + ": delete this directory once you no longer need them");
        }
        int loaded = 0;
        long[] count = {0};
        long[] bytes = {0};
        long[] maxTimestamp = {0};
        List<Integer> damaged = new ArrayList<>();
        for (Part part : parts) {
            if (!disk.isDirectory(part.dir)) {
                continue;
            }
            Outcome outcome = recover(part, count, bytes, maxTimestamp);
            if (outcome != Outcome.EMPTY) {
                loaded++;
            }
            if (outcome == Outcome.DAMAGED) {
                damaged.add(part.id);
            }
        }
        return new Recovery(loaded, count[0], bytes[0], maxTimestamp[0], List.copyOf(damaged));
    }

    private enum Outcome {
        EMPTY,
        LOADED,
        DAMAGED
    }

    /**
     * The files of one partition: generation to path; {@code doubts}: the journals that failed a
     * sync, by generation, with the markers that say where they stop being trusted.
     */
    private record Files(TreeMap<Long, Path> snapshots, TreeMap<Long, Path> logs, TreeMap<Long, Path> doubts) {}

    private Files scan(Part part) throws IOException {
        TreeMap<Long, Path> snapshots = new TreeMap<>();
        TreeMap<Long, Path> logs = new TreeMap<>();
        TreeMap<Long, Path> doubts = new TreeMap<>();
        for (Path file : disk.list(part.dir)) {
            String name = file.getFileName().toString();
            if (name.endsWith(TEMP_SUFFIX)) {
                disk.delete(file);
            } else if (generationOf(name, SNAPSHOT_PREFIX) > 0) {
                snapshots.put(generationOf(name, SNAPSHOT_PREFIX), file);
            } else if (generationOf(name, LOG_PREFIX) > 0) {
                logs.put(generationOf(name, LOG_PREFIX), file);
            } else if (generationOf(name, DOUBT_PREFIX) > 0) {
                doubts.put(generationOf(name, DOUBT_PREFIX), file);
            }
        }
        return new Files(snapshots, logs, doubts);
    }

    private static long generationOf(String name, String prefix) {
        if (!name.startsWith(prefix) || name.length() == prefix.length() || name.length() > prefix.length() + 18) {
            return -1;
        }
        String digits = name.substring(prefix.length());
        return digits.chars().allMatch(Character::isDigit) ? Long.parseLong(digits) : -1;
    }

    private Outcome recover(Part part, long[] count, long[] bytes, long[] maxTimestamp) throws IOException {
        Files files = scan(part);
        long newest = Math.max(
                files.snapshots().isEmpty() ? 0 : files.snapshots().lastKey(),
                files.logs().isEmpty() ? 0 : files.logs().lastKey());
        if (newest == 0) {
            disk.deleteTree(part.dir);
            return Outcome.EMPTY;
        }
        boolean damaged = false;
        // Newest snapshot first; an older one only if the journals after it are all still there.
        List<Long> bases = new ArrayList<>(files.snapshots().descendingKeySet());
        bases.add(0L);
        long base = -1;
        long baseBytes = 0;
        for (long candidate : bases) {
            if (!contiguous(files.logs(), candidate, newest)) {
                continue;
            }
            if (candidate == 0) {
                base = 0;
                break;
            }
            Path snapshot = files.snapshots().get(candidate);
            long read = loadSnapshot(part, snapshot, candidate);
            if (read >= 0) {
                base = candidate;
                baseBytes = disk.size(snapshot);
                bytes[0] += read;
                break;
            }
            damaged = true;
            entries.clear(part.id);
            setAside(snapshot);
        }
        if (base < 0) {
            entries.clear(part.id);
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "Partition " + part.id + " in " + root + " cannot be read back (no intact snapshot with its"
                            + " journals): not loaded, the other copies give it back");
            for (Path file : disk.list(part.dir)) {
                setAside(file);
            }
            disk.deleteTree(part.dir);
            return Outcome.DAMAGED;
        }
        long logBytes = 0;
        Long stoppedAt = null;
        for (Map.Entry<Long, Path> log : files.logs().tailMap(base, false).entrySet()) {
            Path doubt = files.doubts().get(log.getKey());
            Replay replay = replay(part, log.getValue(), log.getKey(), doubt == null ? Long.MAX_VALUE : trusted(doubt));
            bytes[0] += replay.bytes();
            logBytes += disk.size(log.getValue());
            if (replay.damage() != null) {
                long generation = log.getKey();
                LOG.log(
                        System.Logger.Level.WARNING,
                        () -> "Journal " + log.getValue() + " is damaged (" + replay.damage() + "): partition "
                                + part.id + " keeps only the records preceding the damage");
                stoppedAt = generation;
                damaged = true;
                break;
            }
        }
        // Delete what the snapshot covers, then any file after a damage.
        for (Path older : files.snapshots().headMap(base, false).values()) {
            disk.delete(older);
        }
        for (Path covered : files.logs().headMap(base, true).values()) {
            disk.delete(covered);
        }
        part.generation = newest;
        part.snapshotBytes = baseBytes;
        part.logBytes = logBytes;
        if (stoppedAt != null) {
            // Keep what was read as a snapshot, and the damaged journal and those after it aside, so
            // that the next recovery does not stop at the same place and drop later journals.
            for (Path after : files.logs().tailMap(stoppedAt, true).values()) {
                setAside(after);
            }

            long generation = newest + 1;
            writeSnapshotFile(part, generation, persistentEntries(part.id), part.incarnation);
            part.generation = generation;
            part.snapshotBytes = disk.size(part.dir.resolve(SNAPSHOT_PREFIX + generation));
            part.logBytes = 0;
        }
        // The journals the markers distrust were replayed up to them and set aside, or are covered.
        for (Path doubt : files.doubts().values()) {
            disk.delete(doubt);
        }
        int[] loaded = {0};
        entries.forEach(part.id, e -> {
            loaded[0]++;
            maxTimestamp[0] = Math.max(maxTimestamp[0], e.value().timestamp());
        });
        count[0] += loaded[0];
        if (loaded[0] == 0 && !damaged) {
            return Outcome.EMPTY;
        }
        return damaged ? Outcome.DAMAGED : Outcome.LOADED;
    }

    /** Whether the journals {@code base + 1} to {@code newest} are all there. */
    private static boolean contiguous(TreeMap<Long, Path> logs, long base, long newest) {
        for (long g = base + 1; g <= newest; g++) {
            if (!logs.containsKey(g)) {
                return false;
            }
        }
        return true;
    }

    /** Loads a snapshot into the wrapped store; the bytes read, or -1 when it does not read back whole. */
    private long loadSnapshot(Part part, Path file, long generation) throws IOException {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(disk.read(file), CHUNK))) {
            if (!JournalRecords.readHeader(in, JournalRecords.SNAPSHOT_MAGIC, part.id, generation)) {
                warnSnapshot(file, "bad header");
                return -1;
            }
            long bytes = JournalRecords.FILE_HEADER;
            long count = 0;
            while (true) {
                Read read = JournalRecords.next(in);
                if (read instanceof Record record) {
                    bytes += record.bytes();
                    if (record.change() instanceof End end) {
                        if (end.count() != count) {
                            warnSnapshot(file, end.count() + " entries announced, " + count + " read");
                            return -1;
                        }
                        return bytes;
                    }
                    if (!(record.change() instanceof Put put)) {
                        warnSnapshot(file, "unexpected record");
                        return -1;
                    }
                    if (persistent(put.map(), put.key())) {
                        entries.put(part.id, put.map(), put.key(), put.value());
                    }
                    count++;
                } else {
                    warnSnapshot(file, read instanceof Damaged d ? d.reason() : "it ends early");
                    return -1;
                }
            }
        }
    }

    private static void warnSnapshot(Path file, String reason) {
        LOG.log(System.Logger.Level.WARNING, () -> "Snapshot " + file + " is damaged (" + reason + ")");
    }

    /** What replaying one journal gave: bytes read, and why it stopped early ({@code null}: at its end). */
    private record Replay(long bytes, String damage) {}

    /** Bytes of the journal that a doubt marker trusts; 0 when the marker cannot be read. */
    private long trusted(Path doubt) {
        try (InputStream in = disk.read(doubt)) {
            return Long.parseLong(new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).trim());
        } catch (IOException | NumberFormatException e) {
            LOG.log(System.Logger.Level.WARNING, "Unreadable " + doubt + ": its journal is not trusted at all", e);
            return 0;
        }
    }

    /**
     * Replays one journal; {@code trusted}: bytes of it to trust, the records after them were
     * written before a sync that failed, and were refused.
     */
    private Replay replay(Part part, Path file, long generation, long trusted) throws IOException {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(disk.read(file), CHUNK))) {
            if (!JournalRecords.readHeader(in, JournalRecords.LOG_MAGIC, part.id, generation)) {
                // A crash between creating the journal and syncing its header: nothing was written in it.
                return new Replay(0, disk.size(file) >= JournalRecords.FILE_HEADER ? "bad header" : null);
            }
            long bytes = JournalRecords.FILE_HEADER;
            while (true) {
                Read read = JournalRecords.next(in);
                switch (read) {
                    case Record record -> {
                        if (bytes + record.bytes() > trusted) {
                            return new Replay(bytes, "written before a sync that failed: refused");
                        }
                        bytes += record.bytes();
                        apply(part.id, record.change());
                    }
                    case Clean clean -> {
                        return new Replay(bytes, null);
                    }
                    case Torn torn -> {
                        return new Replay(bytes, null); // the write a crash cut short: never acknowledged
                    }
                    case Damaged d -> {
                        return new Replay(bytes, d.reason());
                    }
                }
            }
        }
    }

    private void apply(int partition, Change change) {
        switch (change) {
            case Put put -> {
                if (persistent(put.map(), put.key())) {
                    entries.put(partition, put.map(), put.key(), put.value());
                }
            }
            case Forget forget -> entries.remove(partition, forget.map(), forget.key());
            case DropMap drop -> entries.removeMap(partition, drop.map());
            case End end -> {
                // only in snapshots
            }
        }
    }

    private void setAside(Path file) {
        Path corrupt = root.resolve(CORRUPT_DIR);
        try {
            disk.createDirectories(corrupt);
            Path target = corrupt.resolve(
                    file.getParent().getFileName() + "-" + file.getFileName() + "-" + millis.getAsLong());
            disk.move(file, target);
            LOG.log(System.Logger.Level.WARNING, "Moved " + file + " to " + target);
        } catch (IOException moveFailure) {
            try {
                disk.delete(file);
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Deleted " + file + " after failing to move it to " + corrupt,
                        moveFailure);
            } catch (IOException deleteFailure) {
                if (deleteFailure != moveFailure) deleteFailure.addSuppressed(moveFailure);
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Could not move " + file + " to " + corrupt + " or delete it",
                        deleteFailure);
            }
        }
    }

    // --- journal ------------------------------------------------------------------------------

    private void append(int partition, Change change) {
        ByteBuffer record = JournalRecords.encode(change);
        int size = record.remaining();
        Part part = parts[partition];
        synchronized (part) {
            refuseIfFailed(partition);
            try {
                if (part.log == null) {
                    openLog(part);
                }
                if (part.forcing && sync != Sync.ALWAYS) {
                    part.hold(record); // written once the sync of the journal ends
                } else {
                    part.log.append(record);
                }
            } catch (IOException e) {
                // A torn append retires this journal. The next sync, periodic, shared or at the end
                // of a batch, will see only its successor: force the earlier records here.
                if (sync != Sync.NONE) {
                    try {
                        forceLocked(part);
                    } catch (UncheckedIOException failedSync) {
                        // forceLocked has already stopped persistent writes. Keep both errors.
                        e.addSuppressed(failedSync);
                    }
                }
                abandonLog(part);
                throw new UncheckedIOException(
                        "Cannot write to the journal of partition " + partition + " in " + root + ": " + e.getMessage(),
                        e);
            }
            part.logBytes += size;
            part.logLength += size;
            part.dirty = true;
            part.appended++;
            records.incrementAndGet();
            appended.addAndGet(size);
            EntryId entry = part.grouped ? EntryId.of(change) : null;
            if (entry != null) {
                part.unsynced.remove(entry); // in the order of the changes
                part.unsynced.put(entry, part.appended);
            } else if (sync == Sync.ALWAYS && (part.batch == 0 || part.grouped)) {
                forceLocked(part);
            }
        }
    }

    /** Caller holds the part. Creates the next journal, durably when syncing. */
    private void openLog(Part part) throws IOException {
        boolean newDir = !disk.isDirectory(part.dir);
        if (newDir) {
            disk.createDirectories(part.dir);
            if (sync == Sync.ALWAYS) {
                disk.syncDirectory(root);
            } else if (sync == Sync.INTERVAL) {
                rootPending = true;
            }
        }
        long generation = part.generation + 1;
        StorageDisk.AppendFile log = disk.create(part.dir.resolve(LOG_PREFIX + generation));
        try {
            log.append(JournalRecords.fileHeader(JournalRecords.LOG_MAGIC, part.id, generation));
            if (sync == Sync.ALWAYS) {
                try {
                    log.force();
                } catch (IOException e) {
                    syncFailed(part.id, e);
                    throw e;
                }
                disk.syncDirectory(part.dir);
            } else if (sync == Sync.INTERVAL) {
                // the next syncDirty makes the journal and its name durable
                part.dirty = true;
                part.dirPending = true;
            }
        } catch (IOException e) {
            closeQuietly(log);
            throw e;
        }
        part.log = log;
        part.generation = generation;
        part.logBytes += JournalRecords.FILE_HEADER;
        part.logLength = JournalRecords.FILE_HEADER;
        part.forcedLength = sync == Sync.ALWAYS ? JournalRecords.FILE_HEADER : 0;
        part.forcing = false;
    }

    /**
     * Caller holds the part. After a failed append the journal may end inside a record: the next
     * change goes to a new journal (a reader moves on past a cut-short record at a journal's end).
     */
    private void abandonLog(Part part) {
        if (part.log != null) {
            closeQuietly(part.log);
            part.log = null;
        }
        part.pendingLength = 0;
        part.forcing = false;
    }

    /** Caller holds the part. */
    private void forceLocked(Part part) {
        if (part.log == null || !part.dirty) {
            return;
        }
        long start = System.nanoTime();
        try {
            part.writePending();
            part.log.force();
        } catch (IOException e) {
            lose(part, e);
            throw new UncheckedIOException(
                    "Cannot sync the journal of partition " + part.id + " in " + root + ": " + e.getMessage(), e);
        }
        forced(part, part.appended, part.logLength);
        countSync(System.nanoTime() - start);
    }

    /** Caller holds the part. Its changes up to {@code change}, the first {@code length} bytes of the journal, are on the disk. */
    private static void forced(Part part, long change, long length) {
        part.forced = Math.max(part.forced, change);
        part.forcedLength = Math.max(part.forcedLength, length);
        part.dirty = part.appended > part.forced;
        Iterator<Long> oldest = part.unsynced.values().iterator();
        while (oldest.hasNext() && oldest.next() <= part.forced) {
            oldest.remove();
        }
    }

    /** Caller holds the part, whose open journal failed a sync. */
    private void lose(Part part, IOException e) {
        if (sync == Sync.ALWAYS) {
            recordDoubt(part);
            part.lost = true;
            part.batchLost |= part.batch > 0;
        }
        abandonLog(part);
        syncFailed(part.id, e);
    }

    /** Caller holds the part. What to wait for until the change {@code at} is on the disk; {@code null} when it is. */
    private CompletableFuture<Void> shared(Part part, long at) {
        if (at <= part.forced) {
            return null;
        }
        if (part.lost) {
            return CompletableFuture.failedFuture(notKept(part));
        }
        if (part.syncing != null && at <= part.syncingTo) {
            return part.syncing;
        }
        if (part.nextSync != null) {
            return part.nextSync;
        }
        CompletableFuture<Void> next = new CompletableFuture<>();
        part.nextSync = next;
        if (!part.sharing) {
            part.sharing = true;
            try {
                background.accept(() -> shareSyncs(part));
            } catch (RuntimeException | Error e) {
                part.sharing = false;
                part.nextSync = null;
                throw e;
            }
        }
        return next;
    }

    /** Syncs the journal of the partition once for all the groups that wait, as long as there are some. */
    private void shareSyncs(Part part) {
        while (true) {
            CompletableFuture<Void> waiting;
            StorageDisk.AppendFile log;
            long to;
            long length;
            synchronized (part) {
                waiting = part.nextSync;
                part.nextSync = null;
                if (waiting == null) {
                    part.sharing = false;
                    return;
                }
                to = part.appended;
                part.syncing = waiting;
                part.syncingTo = to;
                log = part.dirty ? part.log : null;
                length = part.logLength;
            }
            long start = System.nanoTime();
            IOException failed = null;
            if (log != null) {
                try {
                    log.force();
                } catch (IOException e) {
                    failed = e;
                } catch (RuntimeException | Error e) {
                    failed = new IOException(e); // nobody may wait for ever
                }
            }
            UncheckedIOException lost;
            synchronized (part) {
                // Otherwise the journal was closed meanwhile: synced first, or lost.
                if (log != null && part.log == log) {
                    if (failed == null) {
                        forced(part, to, length);
                        countSync(System.nanoTime() - start);
                    } else {
                        lose(part, failed);
                    }
                }
                part.syncing = null;
                lost = to <= part.forced ? null : notKept(part);
            }
            if (lost == null) {
                waiting.complete(null);
            } else {
                waiting.completeExceptionally(lost);
            }
        }
    }

    /** Why changes that a group made are not on the disk. */
    private UncheckedIOException notKept(Part part) {
        String why = failure != null ? failure : "the journal is closed";
        return new UncheckedIOException(
                "The journal of partition " + part.id + " in " + root + " did not keep the last changes: " + why,
                new IOException(why));
    }

    /**
     * After a failed sync the operating system may have dropped what it held of the journals, and
     * a later sync may report success all the same: no change is trusted to the journals any more.
     * Every later change of a persistent map is refused, until the node restarts on its disk.
     */
    private synchronized void syncFailed(int partition, IOException e) {
        if (failure == null) {
            lastRefusalLog.set(millis.getAsLong());
            failure = "a sync of the journal of partition " + partition + " in " + root + " failed (" + e.getMessage()
                    + "): changes of the persistent maps are refused until this node restarts";
            LOG.log(System.Logger.Level.ERROR, "Persistent maps: " + failure, e);
        }
    }

    /** Caller holds the part. Throws when the journals are no longer trusted. */
    private void refuseIfFailed(int partition) {
        String why = failure;
        if (why != null) {
            long last = lastRefusalLog.get();
            long now = millis.getAsLong();
            if (now - last >= REFUSAL_LOG_MILLIS && lastRefusalLog.compareAndSet(last, now)) {
                LOG.log(System.Logger.Level.WARNING, "Persistent maps: " + why);
            }
            throw new JournalRefusal(partition, why);
        }
    }

    /**
     * Caller holds the part, whose journal just failed its sync with {@code ALWAYS}: its records
     * after the last successful sync were never confirmed, and must not come back at the next recovery.
     * Records, durably if the disk still allows, where the journal stops being trusted.
     */
    private void recordDoubt(Part part) {
        if (part.log == null) {
            return;
        }
        Path marker = part.dir.resolve(DOUBT_PREFIX + part.generation);
        try {
            writeDurably(marker, Long.toString(part.forcedLength));
        } catch (IOException | UncheckedIOException e) {
            LOG.log(
                    System.Logger.Level.ERROR,
                    "Cannot record where journal " + part.generation + " of partition " + part.id
                            + " stops being trusted: a write refused after the failed sync may come back at"
                            + " the next restart",
                    e);
        }
    }

    private void countSync(long nanos) {
        syncs.incrementAndGet();
        syncNanos.addAndGet(nanos);
        maxSyncNanos.accumulateAndGet(nanos, Math::max);
    }

    /**
     * Syncs the journals changed since their last sync, several at once, then the directories of
     * the journals created meanwhile: what {@link Sync#INTERVAL} runs every interval, and a graceful
     * stop once. Changes go on meanwhile: those of a journal being synced wait in memory, and are
     * written to it as soon as its sync ends, so that no writer stalls behind a sync. With
     * {@link Sync#ALWAYS}, syncs what the groups still wait for, one journal after the other.
     *
     * @return whether every change made before the call is now on the disk. A failed sync is logged,
     *     and the store refuses every later change of a persistent map ({@link #failure()})
     */
    public boolean syncDirty() {
        synchronized (syncing) {
            return syncDirtyLocked();
        }
    }

    private boolean syncDirtyLocked() {
        if (failure != null) {
            return false;
        }
        if (sync == Sync.ALWAYS) {
            try {
                for (Part part : parts) {
                    synchronized (part) {
                        forceLocked(part);
                    }
                }
                return true;
            } catch (UncheckedIOException logged) {
                return false;
            }
        }
        List<StorageDisk.AppendFile> logs = new ArrayList<>();
        Map<StorageDisk.AppendFile, Part> owners = new java.util.IdentityHashMap<>();
        List<Part> dirs = new ArrayList<>();
        boolean rootToSync = rootPending;
        rootPending = false;
        boolean[] synced = {true};
        for (Part part : parts) {
            synchronized (part) {
                if (part.dirty && part.log != null) {
                    try {
                        part.writePending();
                    } catch (IOException e) {
                        abandonLog(part);
                        syncFailed(part.id, e);
                        synced[0] = false;
                        continue;
                    }
                    logs.add(part.log);
                    owners.put(part.log, part);
                    part.forcing = true;
                    part.dirty = false;
                }
                if (part.dirPending) {
                    dirs.add(part);
                    part.dirPending = false;
                }
            }
        }
        if (logs.isEmpty() && dirs.isEmpty() && !rootToSync) {
            return synced[0];
        }
        long start = System.nanoTime();
        java.util.Set<StorageDisk.AppendFile> failed =
                java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        disk.forceAll(logs, (log, e) -> {
            if (e instanceof ClosedChannelException) {
                return; // closed by a snapshot or a drop, which synced it first
            }
            synchronized (failed) {
                failed.add(log);
            }
            synced[0] = false;
            syncFailed(owners.get(log).id, e);
        });
        for (StorageDisk.AppendFile log : logs) {
            Part part = owners.get(log);
            synchronized (part) {
                if (part.log != log) {
                    continue; // rotated or dropped meanwhile, its held records written then
                }
                part.forcing = false;
                if (failed.contains(log)) {
                    continue;
                }
                try {
                    part.writePending();
                } catch (IOException e) {
                    abandonLog(part);
                    syncFailed(part.id, e);
                    synced[0] = false;
                }
            }
        }
        try {
            for (Part part : dirs) {
                disk.syncDirectory(part.dir);
            }
            if (rootToSync) {
                disk.syncDirectory(root);
            }
        } catch (IOException e) {
            for (Part part : dirs) {
                synchronized (part) {
                    part.dirPending = true;
                }
            }
            rootPending |= rootToSync;
            synced[0] = false;
            LOG.log(System.Logger.Level.WARNING, "Cannot sync the journal directories in " + root, e);
        }
        if (!logs.isEmpty()) {
            countSync(System.nanoTime() - start);
        }
        return synced[0];
    }

    /**
     * Why the journals are no longer trusted, after a failed sync: every change of a persistent
     * map is then refused until the node restarts. {@code null} while they are.
     */
    public String failure() {
        return failure;
    }

    // --- snapshots ----------------------------------------------------------------------------

    /**
     * Caller holds the partition lock, after a change. Starts a snapshot when the journals grew past
     * the threshold, no snapshot of the partition is being written, and fewer than {@link
     * #MAX_SNAPSHOTS} of all partitions are: the others start at one of their next changes.
     */
    private void maybeSnapshot(int partition) {
        Part part = parts[partition];
        List<StoredEntry> copy;
        long generation;
        int incarnation;
        synchronized (part) {
            if (closed
                    || failure != null
                    || part.snapshotting
                    || part.log == null
                    || part.logBytes < Math.max(logThreshold, part.snapshotBytes)
                    || (part.snapshotRetryAt != 0 && millis.getAsLong() < part.snapshotRetryAt)) {
                return;
            }
            if (snapshotsRunning.incrementAndGet() > MAX_SNAPSHOTS) {
                snapshotsRunning.decrementAndGet();
                return;
            }
            try {
                if (sync == Sync.NONE) {
                    part.writePending();
                } else {
                    forceLocked(part); // a failed append of held records is a failed sync, not a close error
                }
                part.log.close();
            } catch (IOException e) {
                LOG.log(System.Logger.Level.WARNING, "Cannot close the journal of partition " + partition, e);
            } catch (UncheckedIOException syncFailed) {
                snapshotsRunning.decrementAndGet();
                if (part.grouped) {
                    return; // the change is made: what its group waits for tells of the failure
                }
                throw syncFailed; // the change that called is refused
            } finally {
                part.log = null;
                part.forcing = false;
            }
            generation = part.generation;
            incarnation = part.incarnation;
            copy = persistentEntries(partition);
            part.snapshotting = true;
        }
        background.accept(() -> snapshot(part, generation, copy, incarnation));
    }

    private List<StoredEntry> persistentEntries(int partition) {
        List<StoredEntry> copy = new ArrayList<>();
        entries.forEach(partition, e -> {
            if (persistent(e.map(), e.key())) {
                copy.add(e);
            }
        });
        return copy;
    }

    private void snapshot(Part part, long generation, List<StoredEntry> copy, int incarnation) {
        try {
            writeSnapshotFile(part, generation, copy, incarnation);
        } catch (IOException | RuntimeException e) {
            long wait;
            synchronized (part) {
                // Each attempt closes a journal and copies the partition: a disk too full for a
                // snapshot would otherwise get a new journal and a full copy at every change.
                wait = part.snapshotRetryMillis == 0
                        ? SNAPSHOT_RETRY_MILLIS
                        : Math.min(SNAPSHOT_RETRY_MAX_MILLIS, part.snapshotRetryMillis * 2);
                part.snapshotRetryMillis = wait;
                part.snapshotRetryAt = millis.getAsLong() + wait;
            }
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Cannot write a snapshot of partition " + part.id + " in " + root
                            + ": the journals stay, next attempt in " + wait + " ms at the earliest",
                    e);
        } finally {
            synchronized (part) {
                part.snapshotting = false;
            }
            snapshotsRunning.decrementAndGet();
        }
    }

    /**
     * Writes {@code snapshot-<generation>} durably, then deletes the files it covers. Does nothing
     * when the partition's files were dropped meanwhile, or the store closed.
     */
    private void writeSnapshotFile(Part part, long generation, List<StoredEntry> copy, int incarnation)
            throws IOException {
        Path temp = part.dir.resolve(SNAPSHOT_PREFIX + generation + "." + incarnation + TEMP_SUFFIX);
        synchronized (part) {
            if (closed || part.incarnation != incarnation) {
                return;
            }
            disk.createDirectories(part.dir);
        }
        long size = JournalRecords.FILE_HEADER;
        try (StorageDisk.AppendFile out = disk.create(temp)) {
            ByteBuffer chunk = ByteBuffer.allocate(CHUNK);
            chunk.put(JournalRecords.fileHeader(JournalRecords.SNAPSHOT_MAGIC, part.id, generation));
            for (StoredEntry e : copy) {
                ByteBuffer record = JournalRecords.encode(new Put(e.map(), e.key(), e.value()));
                size += record.remaining();
                chunk = write(out, chunk, record);
            }
            ByteBuffer end = JournalRecords.encode(new End(copy.size()));
            size += end.remaining();
            chunk = write(out, chunk, end);
            chunk.flip();
            out.append(chunk);
            // In every mode: the journals it replaces are deleted next.
            out.force();
        } catch (IOException | RuntimeException e) {
            disk.delete(temp);
            throw e;
        }
        synchronized (part) {
            if (closed || part.incarnation != incarnation) {
                disk.delete(temp);
                return;
            }
            disk.move(temp, part.dir.resolve(SNAPSHOT_PREFIX + generation));
            disk.syncDirectory(part.dir);
            part.dirPending = false;
            if (rootPending || sync == Sync.NONE) {
                disk.syncDirectory(root); // with NONE, the partition's directory may be new
            }
            long freed = 0;
            for (Path file : disk.list(part.dir)) {
                String name = file.getFileName().toString();
                long log = generationOf(name, LOG_PREFIX);
                long snapshot = generationOf(name, SNAPSHOT_PREFIX);
                if (log > 0 && log <= generation) {
                    freed += disk.size(file);
                    disk.delete(file);
                } else if (snapshot > 0 && snapshot < generation) {
                    disk.delete(file);
                }
            }
            part.logBytes = Math.max(0, part.logBytes - freed);
            part.snapshotBytes = size;
            part.snapshotRetryAt = 0;
            part.snapshotRetryMillis = 0;
            snapshots.incrementAndGet();
            lastSnapshotAt.set(millis.getAsLong());
        }
    }

    /** Adds {@code record} to {@code chunk}, appending the chunk to {@code out} when full; returns the chunk to go on with. */
    private static ByteBuffer write(StorageDisk.AppendFile out, ByteBuffer chunk, ByteBuffer record)
            throws IOException {
        if (record.remaining() > chunk.remaining()) {
            chunk.flip();
            out.append(chunk);
            chunk.clear();
            if (record.remaining() > chunk.capacity()) {
                out.append(record);
                return chunk;
            }
        }
        chunk.put(record);
        return chunk;
    }

    // --- liveness -----------------------------------------------------------------------------

    /**
     * When the node using this store was last known alive ({@link #markAlive}), in milliseconds
     * since the epoch; 0 when never recorded.
     */
    public long lastAlive() {
        String text = readSmall(ALIVE_FILE);
        try {
            return text == null || text.isBlank() ? 0 : Long.parseLong(text.trim());
        } catch (NumberFormatException e) {
            LOG.log(System.Logger.Level.WARNING, "Unreadable " + root.resolve(ALIVE_FILE) + ": treated as never alive");
            return 0;
        }
    }

    /**
     * Records, durably whatever the sync mode, that the node using this store is alive at {@code
     * now}; see {@link #lastAlive}.
     */
    public void markAlive(long now) {
        writeSmall(ALIVE_FILE, Long.toString(now));
    }

    /** The lines last given to {@link #writeBaseline}; empty when none. */
    public List<String> readBaseline() {
        String text = readSmall(BASELINE_FILE);
        return text == null ? List.of() : text.lines().filter(l -> !l.isBlank()).toList();
    }

    /** Replaces the baseline lines, durably whatever the sync mode. */
    public void writeBaseline(List<String> lines) {
        writeSmall(BASELINE_FILE, String.join("\n", lines) + "\n");
    }

    /** The content of a small file of the root; {@code null} when it does not exist or cannot be read. */
    private String readSmall(String name) {
        Path file = root.resolve(name);
        try (InputStream in = disk.read(file)) {
            return new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        } catch (java.nio.file.NoSuchFileException e) {
            return null;
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "Unreadable " + file, e);
            return null;
        }
    }

    /** Replaces a small file of the root atomically and durably: written aside, synced, renamed. */
    private void writeSmall(String name, String content) {
        Path file = root.resolve(name);
        try {
            writeDurably(file, content);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot write " + file, e);
        }
    }

    /** Replaces {@code file} atomically and durably: written aside, synced, renamed, directory synced. */
    private void writeDurably(Path file, String content) throws IOException {
        Path temp = file.resolveSibling(file.getFileName() + TEMP_SUFFIX);
        try (StorageDisk.AppendFile out = disk.create(temp)) {
            out.append(ByteBuffer.wrap(content.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            out.force();
        }
        disk.move(temp, file);
        disk.syncDirectory(file.getParent());
    }

    /** Drops every partition's files and entries: the node starts without the data it kept. */
    public void discard() {
        for (Part part : parts) {
            clear(part.id);
        }
    }

    /**
     * Drops every partition's entries, and moves its files to a new directory of {@value #ASIDE_DIR}. A failure
     * or a crash in between leaves each partition whole in one place or the other.
     */
    public Path setAside() {
        String name = ASIDE_NAME.format(Instant.ofEpochMilli(millis.getAsLong()));
        Path parent = root.resolve(ASIDE_DIR);
        Path aside = parent.resolve(name);
        for (int i = 2; disk.exists(aside); i++) {
            aside = parent.resolve(name + "-" + i);
        }
        try {
            disk.createDirectories(aside);
            disk.syncDirectory(root);
            disk.syncDirectory(parent);
            // A member without this file trusts none of its copies.
            long alive = lastAlive();
            writeDurably(aside.resolve(ALIVE_FILE), Long.toString(alive > 0 ? alive : millis.getAsLong()));
            for (Part part : parts) {
                synchronized (part) {
                    detach(part, aside.resolve(Integer.toString(part.id)));
                }
                entries.clear(part.id);
            }
            disk.syncDirectory(aside);
            disk.syncDirectory(root);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot set the persistent maps in " + root + " aside in " + aside, e);
        }
        return aside;
    }

    public Stats stats() {
        long logBytes = 0;
        long snapshotBytes = 0;
        for (Part part : parts) {
            synchronized (part) {
                logBytes += part.logBytes;
                snapshotBytes += part.snapshotBytes;
            }
        }
        return new Stats(
                logBytes,
                snapshotBytes,
                records.get(),
                appended.get(),
                syncs.get(),
                syncNanos.get(),
                maxSyncNanos.get(),
                snapshots.get(),
                lastSnapshotAt.get());
    }

    /**
     * Closes the journals and releases the directory, without syncing: what a crash leaves (the
     * operating system still writes what was appended). Sync first for a graceful stop.
     */
    @Override
    public void close() {
        closed = true;
        for (Part part : parts) {
            synchronized (part) {
                if (part.log != null) {
                    try {
                        part.writePending();
                    } catch (IOException e) {
                        LOG.log(
                                System.Logger.Level.WARNING,
                                "Cannot write the last changes of partition " + part.id,
                                e);
                    }
                    closeQuietly(part.log);
                    part.log = null;
                }
            }
        }
        try {
            lock.close();
        } catch (Exception ignored) {
            // released with the process anyway
        }
    }

    private static void closeQuietly(StorageDisk.AppendFile file) {
        try {
            file.close();
        } catch (IOException ignored) {
            // nothing more to do
        }
    }

    @Override
    public String toString() {
        return "journal " + root + " (" + sync.name().toLowerCase(java.util.Locale.ROOT) + ")";
    }

    // --- PartitionStore -----------------------------------------------------------------------

    @Override
    public Versioned get(int partition, String map, byte[] key) {
        return entries.get(partition, map, key);
    }

    @Override
    public EntryVersion version(int partition, String map, byte[] key) {
        return entries.version(partition, map, key);
    }

    @Override
    public void put(int partition, String map, byte[] key, Versioned value) {
        if (!persistent(map, key)) {
            entries.put(partition, map, key, value);
            return;
        }
        entries.putAfter(partition, map, key, value, () -> append(partition, new Put(map, key, value)));
        maybeSnapshot(partition);
    }

    @Override
    public void remove(int partition, String map, byte[] key) {
        if (persistent(map, key) && entries.get(partition, map, key) != null) {
            append(partition, new Forget(map, key));
            entries.remove(partition, map, key);
            maybeSnapshot(partition);
            return;
        }
        entries.remove(partition, map, key);
    }

    @Override
    public void removeIf(int partition, Predicate<StoredEntry> filter) {
        List<StoredEntry> doomed = new ArrayList<>();
        entries.forEach(partition, e -> {
            if (filter.test(e)) {
                doomed.add(e);
            }
        });
        inBatch(partition, () -> doomed.forEach(e -> remove(partition, e.map(), e.key())));
    }

    @Override
    public void removeMap(int partition, String map) {
        if (persistent(map) && entries.maps(partition).contains(map)) {
            append(partition, new DropMap(map));
            entries.removeMap(partition, map);
            maybeSnapshot(partition);
            return;
        }
        entries.removeMap(partition, map);
    }

    /**
     * Drops the partition's files (atomically: renamed away, then deleted) and its entries. When the
     * rename fails nothing is dropped, files, entries and journal state alike.
     */
    @Override
    public void clear(int partition) {
        Part part = parts[partition];
        Path dropped = root.resolve(part.id + DROPPED_SUFFIX);
        synchronized (part) {
            try {
                if (disk.isDirectory(part.dir)) {
                    disk.deleteTree(dropped);
                }
                detach(part, dropped);
            } catch (IOException e) {
                // Nothing dropped: the files, the entries and this state still agree.
                throw new UncheckedIOException("Cannot drop the files of partition " + partition + " in " + root, e);
            }
        }
        entries.clear(partition); // the files are gone from the partition's directory: so are its entries
        synchronized (part) {
            try {
                if (sync != Sync.NONE) {
                    disk.syncDirectory(root);
                }
                disk.deleteTree(dropped);
            } catch (IOException e) {
                // A crash may still bring the renamed files back: the clear is not durable.
                throw new UncheckedIOException("Cannot drop the files of partition " + partition + " in " + root, e);
            }
        }
    }

    /**
     * Caller holds the part. Renames its directory, if any, to {@code target}, and starts its journal again from
     * nothing; changes nothing when the rename fails. Syncs first what groups still wait for: the copy they
     * changed may have gone to another member since.
     */
    private void detach(Part part, Path target) throws IOException {
        if (sync == Sync.ALWAYS) {
            try {
                forceLocked(part);
            } catch (UncheckedIOException logged) {
                // the groups hear of it
            }
        }
        if (disk.isDirectory(part.dir)) {
            disk.move(part.dir, target);
        }
        if (part.log != null) {
            closeQuietly(part.log);
            part.log = null;
        }
        part.incarnation++;
        part.generation = 0;
        part.logBytes = 0;
        part.snapshotBytes = 0;
        part.snapshotRetryAt = 0;
        part.snapshotRetryMillis = 0;
        part.dirty = false;
        part.pendingLength = 0;
        part.forcing = false;
        part.unsynced.clear();
    }

    /** The writes of a batch are synced once, when the outermost batch ends. */
    @Override
    public void inBatch(int partition, Runnable writes) {
        Part part = parts[partition];
        synchronized (part) {
            part.batch++;
        }
        try {
            writes.run();
        } finally {
            synchronized (part) {
                part.batch--;
                if (part.batch == 0) {
                    boolean lost = part.batchLost;
                    part.batchLost = false;
                    if (lost) {
                        // The sync that failed covered earlier writes of the batch, already returned.
                        throw new UncheckedIOException(
                                "Cannot sync the journal of partition " + partition + " in " + root,
                                new IOException(failure));
                    }
                    if (sync == Sync.ALWAYS) {
                        forceLocked(part);
                    }
                }
            }
        }
    }

    /** With {@code ALWAYS}, the writes of a group share a sync with those of others, after the group. */
    @Override
    public CompletableFuture<Void> inGroup(int partition, String map, byte[] key, Runnable writes) {
        Part part = parts[partition];
        long before;
        boolean groups;
        synchronized (part) {
            before = part.appended;
            groups = sync == Sync.ALWAYS && part.batch == 0;
            if (groups) {
                part.batch++;
                part.grouped = true;
            }
        }
        if (!groups) {
            inBatch(partition, writes);
            return null;
        }
        boolean ended = false;
        try {
            writes.run();
            ended = true;
        } finally {
            synchronized (part) {
                part.batch--;
                part.grouped = false;
                part.batchLost = false; // what the group waits for says so
                if (!ended) {
                    forceLocked(part); // nobody will wait for what it changed before it failed
                }
            }
        }
        synchronized (part) {
            Long last = key == null || part.appended > before
                    ? Long.valueOf(part.appended)
                    : part.unsynced.get(new EntryId(map, ByteBuffer.wrap(key)));
            return last == null ? null : shared(part, last);
        }
    }

    @Override
    public void forEach(int partition, Consumer<StoredEntry> action) {
        entries.forEach(partition, action);
    }

    @Override
    public void forEach(int partition, String map, Consumer<StoredEntry> action) {
        entries.forEach(partition, map, action);
    }

    @Override
    public Set<String> maps(int partition) {
        return entries.maps(partition);
    }

    @Override
    public void forEachVersion(int partition, Consumer<EntryVersion> action) {
        entries.forEachVersion(partition, action);
    }

    @Override
    public long forEachVersion(int partition, String map, long cursor, int limit, Consumer<EntryVersion> action) {
        return entries.forEachVersion(partition, map, cursor, limit, action);
    }

    @Override
    public boolean isEmpty(int partition) {
        return entries.isEmpty(partition);
    }

    @Override
    public void touch(int partition, String map, byte[] key, long millis) {
        entries.touch(partition, map, key, millis);
    }

    @Override
    public EntryAccess access(int partition, String map, byte[] key) {
        return entries.access(partition, map, key);
    }

    @Override
    public int liveCount(int partition, String map) {
        return entries.liveCount(partition, map);
    }

    @Override
    public int expiringCount(int partition, String map) {
        return entries.expiringCount(partition, map);
    }

    @Override
    public int removedCount(int partition, String map) {
        return entries.removedCount(partition, map);
    }

    @Override
    public long liveBytes(int partition, String map) {
        return entries.liveBytes(partition, map);
    }

    @Override
    public long estimatedBytes(int partition, String map) {
        return entries.estimatedBytes(partition, map);
    }

    @Override
    public List<StoredEntry> sample(int partition, String map, int count, RandomGenerator random) {
        return entries.sample(partition, map, count, random);
    }
}
