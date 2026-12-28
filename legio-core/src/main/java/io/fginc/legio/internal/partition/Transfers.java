package io.fginc.legio.internal.partition;

import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.StoredEntry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The copies of partitions this member gives out in chunks ({@link PartitionMessages.Pull}). The
 * versions of the copy are taken once, when chunk 0 of a transfer is asked, without their values;
 * each chunk reads the values of its entries when it is composed, at most {@link #CHUNK_BYTES}
 * (an entry larger than that goes alone): a transfer never holds more than one chunk of values,
 * however large the partition. An entry changed since gives its current version, one removed
 * since is skipped. The last chunk served may be asked again (its answer was lost); any other
 * chunk out of order, or of a transfer this member no longer knows, is refused and the asker
 * starts over. A transfer nobody asks for during {@code idle} is forgotten. At most {@link
 * #MAX_SERVED} transfers are open at once: past it a new one is refused, and its asker tries again.
 *
 * <p>Thread-safe.
 */
final class Transfers {

    /** Most bytes of entries in one chunk, as {@link #size} estimates them. */
    static final int CHUNK_BYTES = io.fginc.legio.internal.net.Messenger.PIECE_BYTES;

    /** Transfers a member serves at once. */
    static final int MAX_SERVED = 16;

    /** Reads the current entries of some versions of a partition: values included, removed ones left out. */
    @FunctionalInterface
    interface Loader {
        List<StoredEntry> load(List<EntryVersion> versions);
    }

    /**
     * What a transfer gives: the versions of the entries, how to read them, and what comes with
     * the first chunk. The last chunk repeats the receipts for confirmation.
     */
    record Snapshot(
            List<EntryVersion> versions,
            Loader loader,
            Map<String, EventMark> eventMarks,
            List<Handover.Payload> handover) {

        /** Subscription announcements travel only once, including on a single-chunk transfer. */
        List<byte[]> items(boolean first, boolean last) {
            if (!first && !last || handover.isEmpty()) return List.of();
            return handover.stream()
                    .filter(item -> first || item.confirm())
                    .map(Handover.Payload::bytes)
                    .toList();
        }

        /** A snapshot of entries already in memory. */
        static Snapshot of(
                List<StoredEntry> entries, Map<String, EventMark> eventMarks, List<Handover.Payload> handover) {
            Map<EntryKey, StoredEntry> byKey = new HashMap<>();
            List<EntryVersion> versions = new ArrayList<>(entries.size());
            for (StoredEntry e : entries) {
                byKey.put(new EntryKey(e.map(), e.key()), e);
                versions.add(EntryVersion.of(e));
            }
            return new Snapshot(
                    versions,
                    part -> part.stream()
                            .map(v -> byKey.get(new EntryKey(v.map(), v.key())))
                            .toList(),
                    eventMarks,
                    handover);
        }
    }

    private record EntryKey(String map, java.nio.ByteBuffer key) {
        EntryKey(String map, byte[] key) {
            this(map, java.nio.ByteBuffer.wrap(key));
        }
    }

    /** One chunk; {@code last}: none follows. */
    record Chunk(List<StoredEntry> entries, Map<String, EventMark> eventMarks, List<byte[]> handover, boolean last) {}

    private static final class Session {
        final int partition;
        final Snapshot snapshot;
        /** Next chunk expected. */
        int seq;
        /** Index of the first entry of chunk {@code seq}, and of chunk {@code seq - 1}. */
        int next;

        int previous;
        /** Grows at each chunk served: an expiry check that sees it unchanged forgets the session. */
        long touches;
        /** Its last chunk was served: kept only in case it is asked again, not counted as served. */
        boolean done;

        Session(int partition, Snapshot snapshot) {
            this.partition = partition;
            this.snapshot = snapshot;
        }
    }

    private final Scheduler scheduler;
    private final Duration idle;
    private final Map<Long, Session> sessions = new HashMap<>();

    /** @param idle how long a transfer is kept without any chunk asked */
    Transfers(Scheduler scheduler, Duration idle) {
        this.scheduler = scheduler;
        this.idle = idle;
    }

    /** Estimated bytes of an entry on the wire. */
    static long size(EntryVersion v) {
        return 48L + v.map().length() + v.key().length + v.length() + v.writer().length();
    }

    /** End (exclusive) of the chunk of {@code versions} that starts at {@code from}: at least one entry. */
    static int cut(List<EntryVersion> versions, int from) {
        long bytes = 0;
        int end = from;
        while (end < versions.size()) {
            long size = size(versions.get(end));
            if (end > from && bytes + size > CHUNK_BYTES) {
                break;
            }
            bytes += size;
            end++;
        }
        return end;
    }

    /**
     * The versions of {@code versions} in the Merkle ranges where they differ from {@code leaves},
     * the leaves of another copy; all of them when {@code leaves} is empty (that copy is empty or
     * unknown). Each version needs its digest, or must be a removal.
     */
    static List<EntryVersion> differing(List<EntryVersion> versions, byte[] leaves) {
        if (leaves == null || leaves.length == 0) {
            return versions;
        }
        Set<Integer> ranges = new HashSet<>(tree(versions).differences(leaves));
        if (ranges.size() == MerkleTree.FANOUT) {
            return versions;
        }
        List<EntryVersion> kept = new ArrayList<>();
        for (EntryVersion v : versions) {
            if (ranges.contains(MerkleTree.range(v.map(), v.key()))) {
                kept.add(v);
            }
        }
        return kept;
    }

    /** The Merkle leaves of a copy; empty for an empty copy, which needs every entry of another. */
    static byte[] leaves(List<EntryVersion> versions) {
        return versions.isEmpty() ? new byte[0] : tree(versions).leaves();
    }

    private static MerkleTree tree(List<EntryVersion> versions) {
        return new MerkleTree(
                versions.stream().map(v -> new MerkleTree.Item(v, null)).toList());
    }

    /**
     * Opens transfer {@code id} of {@code partition} on {@code snapshot}, replacing one of the same
     * id; false, and nothing opened, when {@link #MAX_SERVED} other transfers are open.
     */
    boolean open(long id, int partition, Snapshot snapshot) {
        Session session = new Session(partition, snapshot);
        synchronized (this) {
            if (!sessions.containsKey(id) && serving() >= MAX_SERVED) {
                return false;
            }
            sessions.put(id, session);
        }
        expireLater(id, session, -1);
        return true;
    }

    /** Whether a new transfer would be refused now. */
    synchronized boolean full() {
        return serving() >= MAX_SERVED;
    }

    private int serving() {
        int serving = 0;
        for (Session session : sessions.values()) {
            if (!session.done) serving++;
        }
        return serving;
    }

    /**
     * Chunk {@code seq} of transfer {@code id}; {@code null} when this member does not know the
     * transfer, or cannot serve that chunk. The last chunk too may be asked again, until the transfer
     * is forgotten for being idle. Reads the values of the chunk, outside this object's lock.
     */
    Chunk chunk(long id, int partition, int seq) {
        Snapshot snapshot;
        int from;
        int end;
        synchronized (this) {
            Session session = sessions.get(id);
            if (session == null || session.partition != partition) {
                return null;
            }
            if (seq == session.seq) {
                from = session.next;
            } else if (seq == session.seq - 1) {
                from = session.previous; // the answer to it was lost: the same chunk again
            } else {
                return null;
            }
            snapshot = session.snapshot;
            end = cut(snapshot.versions(), from);
            if (seq == session.seq) {
                session.previous = from;
                session.next = end;
                session.seq++;
            }
            session.touches++;
            session.done |= end >= snapshot.versions().size();
        }
        boolean first = seq == 0;
        boolean last = end >= snapshot.versions().size();
        return new Chunk(
                load(snapshot.loader(), snapshot.versions().subList(from, end)),
                first ? snapshot.eventMarks() : Map.of(),
                snapshot.items(first, last),
                last);
    }

    /** The current entries of {@code versions}, read by {@code loader}: those removed since left out. */
    static List<StoredEntry> load(Loader loader, List<EntryVersion> versions) {
        if (versions.isEmpty()) {
            return List.of();
        }
        List<StoredEntry> entries = new ArrayList<>(versions.size());
        for (StoredEntry e : loader.load(versions)) {
            if (e != null) {
                entries.add(e);
            }
        }
        return entries;
    }

    /** Transfers open now. */
    synchronized int open() {
        return sessions.size();
    }

    private void expireLater(long id, Session session, long seen) {
        scheduler.schedule(idle, () -> {
            long touches;
            synchronized (this) {
                if (sessions.get(id) != session) {
                    return;
                }
                touches = session.touches;
                if (touches == seen) {
                    sessions.remove(id);
                    return;
                }
            }
            expireLater(id, session, touches);
        });
    }
}
