package io.fginc.legio.raft;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The log of one Raft group in memory: what the last snapshot covers (index, term, time and voting
 * members at its index), then the entries after it. Index 0 is the empty log, whose members are
 * the initial CP members. Not thread-safe: its {@link RaftNode} guards it.
 */
final class RaftLog {

    private long snapshotIndex;
    private long snapshotTerm;
    private long snapshotTime;
    private List<Peer> snapshotPeers;
    /** {@code entries.get(i)} is at index {@code snapshotIndex + 1 + i}. */
    private final ArrayList<LogEntry> entries = new ArrayList<>();
    /** The configuration entries among {@link #entries}, by index. */
    private final TreeMap<Long, List<Peer>> configs = new TreeMap<>();

    RaftLog(List<Peer> initialPeers) {
        this.snapshotPeers = List.copyOf(initialPeers);
    }

    /** Sets the voting members of the empty log: the initial CP members, when the groups form. */
    void initialPeers(List<Peer> peers) {
        snapshotPeers = List.copyOf(peers);
    }

    long snapshotIndex() {
        return snapshotIndex;
    }

    long snapshotTerm() {
        return snapshotTerm;
    }

    long snapshotTime() {
        return snapshotTime;
    }

    List<Peer> snapshotPeers() {
        return snapshotPeers;
    }

    long lastIndex() {
        return snapshotIndex + entries.size();
    }

    long lastTerm() {
        return entries.isEmpty() ? snapshotTerm : entries.getLast().term();
    }

    long lastTime() {
        return entries.isEmpty() ? snapshotTime : entries.getLast().time();
    }

    /** The term of the entry at {@code index}; -1 when the log does not hold it (compacted or beyond). */
    long termAt(long index) {
        if (index == snapshotIndex) {
            return snapshotTerm;
        }
        if (index < snapshotIndex || index > lastIndex()) {
            return -1;
        }
        return entries.get((int) (index - snapshotIndex - 1)).term();
    }

    /** The entry at {@code index}, which must be held: after the snapshot, at most {@link #lastIndex()}. */
    LogEntry get(long index) {
        return entries.get((int) (index - snapshotIndex - 1));
    }

    /** Entries from {@code from} on, at most {@code maxBytes} of them but at least one when there is one. */
    List<LogEntry> slice(long from, int maxBytes) {
        List<LogEntry> out = new ArrayList<>();
        int bytes = 0;
        for (long i = from; i <= lastIndex(); i++) {
            LogEntry e = get(i);
            if (!out.isEmpty() && bytes + e.size() > maxBytes) {
                break;
            }
            out.add(e);
            bytes += e.size();
        }
        return out;
    }

    /** Last index to discard so the entries through {@code index} fit both retention limits. */
    long retainedBase(long index, int maxEntries, long maxBytes) {
        long first = Math.max(snapshotIndex, index - maxEntries);
        long base = index;
        while (base > first) {
            maxBytes -= get(base).size();
            if (maxBytes < 0) break;
            base--;
        }
        return base;
    }

    /** The entries after {@code index}, for a storage that rewrites its log. */
    List<LogEntry> after(long index) {
        return List.copyOf(entries.subList((int) (Math.max(index, snapshotIndex) - snapshotIndex), entries.size()));
    }

    /**
     * Appends {@code entry}; a configuration entry whose peers cannot be read is refused and the log
     * left as it was.
     *
     * @throws java.io.UncheckedIOException if {@code entry} is a configuration entry that cannot be read
     */
    void append(LogEntry entry) {
        List<Peer> peers = entry.kind() == LogEntry.CONFIG ? entry.peers() : null;
        entries.add(entry);
        if (peers != null) {
            configs.put(lastIndex(), peers);
        }
    }

    /** Drops the entries from {@code index} on; {@code index} is after the snapshot. */
    void truncateFrom(long index) {
        int keep = (int) (index - snapshotIndex - 1);
        entries.subList(keep, entries.size()).clear();
        configs.tailMap(index, true).clear();
    }

    /**
     * Makes the entries up to {@code index} a snapshot with this term, time and peers; the entries
     * after it are kept when the log holds {@code index} with {@code term}, dropped otherwise.
     */
    void compact(long index, long term, long time, List<Peer> peers) {
        if (index <= lastIndex() && termAt(index) == term && index >= snapshotIndex) {
            entries.subList(0, (int) (index - snapshotIndex)).clear();
        } else {
            entries.clear();
        }
        Map<Long, List<Peer>> kept = new TreeMap<>(configs.tailMap(index, false));
        configs.clear();
        if (!entries.isEmpty()) {
            configs.putAll(kept);
        }
        snapshotIndex = index;
        snapshotTerm = term;
        snapshotTime = time;
        snapshotPeers = List.copyOf(peers);
    }

    /** The voting members from the last configuration entry, committed or not, or the snapshot's. */
    List<Peer> peers() {
        return configs.isEmpty() ? snapshotPeers : configs.lastEntry().getValue();
    }

    /** The index of the last configuration entry; the snapshot's index when the log holds none. */
    long configIndex() {
        return configs.isEmpty() ? snapshotIndex : configs.lastKey();
    }

    /** The voting members as of {@code index}, for a snapshot taken there. */
    List<Peer> peersAt(long index) {
        Map.Entry<Long, List<Peer>> e = configs.floorEntry(index);
        return e != null ? e.getValue() : snapshotPeers;
    }
}
