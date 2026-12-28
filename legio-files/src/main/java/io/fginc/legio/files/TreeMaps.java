package io.fginc.legio.files;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.engine.EngineHost.KeyValue;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * The maps of one file tree, keyed by strings, with cluster failures turned into {@link IOException}s
 * naming the tree, and a compare-and-set loop for read-modify-write changes.
 *
 * <p>A compare-and-set whose answer is lost (its primary died after applying it, or did not answer
 * in time) ends with an unknown outcome. The loops here then read the entry again: one that holds
 * exactly the value they wrote counts as done, any other value as a swap that lost to another write.
 *
 * <p>{@link #confirmed} gives the same maps with writes that end only once every copy the members
 * present allow holds them. There, a value found after a lost answer is written again over itself
 * until its copies confirm it. A write that fails may be applied on some copies: undo it.
 */
final class TreeMaps {

    /** Computes the next value of an entry from the current one; {@code null} means absent. */
    @FunctionalInterface
    interface Change {
        byte[] apply(byte[] current) throws IOException;
    }

    /** Tries of a confirmed write whose copies did not all answer, each as long as a call may take. */
    private static final int CONFIRM_ATTEMPTS = 3;

    private final String tree;
    private final BinaryMaps maps;
    /** Level of the writes; {@code null}: backups are written too, but may fail. */
    private final Consistency writes;

    TreeMaps(String tree, BinaryMaps maps) {
        this(tree, maps, null);
    }

    private TreeMaps(String tree, BinaryMaps maps, Consistency writes) {
        this.tree = tree;
        this.maps = maps;
        this.writes = writes;
    }

    /** These maps, with writes confirmed by every copy the members present allow. */
    TreeMaps confirmed() {
        return new TreeMaps(tree, maps, Consistency.AVAILABLE);
    }

    /** Stores {@code value}, whatever the entry holds: for an entry nobody else writes. */
    void set(String map, String key, byte[] value) throws IOException {
        for (int attempt = 1; ; attempt++) {
            try {
                maps.set(writes, map, key.getBytes(StandardCharsets.UTF_8), value);
                return;
            } catch (LegioException e) {
                // Superseded: by an earlier try, whose answer was lost, since nobody else writes the entry.
                if (attempt >= CONFIRM_ATTEMPTS
                        || !(mayPassLater(e) || maps.classify(e) == BinaryMaps.Failure.SUPERSEDED)) {
                    throw failure(e);
                }
            }
        }
    }

    /** Whether a confirmed write failed for copies that did not answer, and not for a refusal. */
    private boolean mayPassLater(LegioException e) {
        return maps.classify(e) == BinaryMaps.Failure.UNCONFIRMED;
    }

    byte[] get(String map, String key) throws IOException {
        return get(null, map, key);
    }

    byte[] get(Consistency level, String map, String key) throws IOException {
        try {
            return maps.get(level, map, key.getBytes(StandardCharsets.UTF_8));
        } catch (LegioException e) {
            throw failure(e);
        }
    }

    void delete(Consistency level, String map, String key) throws IOException {
        try {
            maps.delete(level, map, key.getBytes(StandardCharsets.UTF_8));
        } catch (LegioException e) {
            throw failure(e);
        }
    }

    /**
     * Stores {@code value} if the key is absent; false if it was present. When the answer is lost,
     * reads the entry: true if it holds {@code value}, again if it is still absent.
     */
    boolean putIfAbsent(String map, String key, byte[] value) throws IOException {
        for (int attempt = 1; ; attempt++) {
            Boolean stored = settled(map, key, null, value, attempt);
            if (stored != null) {
                return stored;
            }
            byte[] now = get(map, key);
            if (now != null) {
                return Arrays.equals(now, value) && confirm(map, key, value);
            }
        }
    }

    /**
     * Removes the key; false if it was absent. When the answer is lost, reads the entry: true if it
     * is gone (perhaps absent already), again if it is still there.
     */
    boolean delete(String map, String key) throws IOException {
        for (int attempt = 1; ; attempt++) {
            Boolean removed = settled(map, key, null, null, attempt);
            if (removed != null) {
                return removed;
            }
            if (get(map, key) == null) {
                return true;
            }
        }
    }

    /**
     * Compare-and-set (unconditional delete if both values are null); {@code null} when its answer was lost, or when copies did not
     * confirm it in time: the entry tells. Confirmed writes give up at the last attempt.
     */
    private Boolean settled(String map, String key, byte[] current, byte[] next, int attempt) throws IOException {
        try {
            byte[] k = key.getBytes(StandardCharsets.UTF_8);
            return current == null && next == null
                    ? maps.delete(writes, map, k)
                    : maps.compareAndSet(writes, map, k, current, next);
        } catch (LegioException e) {
            // Superseded: not applied, a newer version is there. The caller reads it and decides again.
            if (maps.classify(e) == BinaryMaps.Failure.SUPERSEDED
                    || mayPassLater(e) && (writes == null || attempt < CONFIRM_ATTEMPTS)) {
                return null;
            }
            throw failure(e);
        }
    }

    /**
     * Ends once the copies hold {@code value}, found in the entry after a lost answer, by writing it
     * over itself; false if the entry changed meanwhile. Nothing to do without confirmed writes.
     */
    private boolean confirm(String map, String key, byte[] value) throws IOException {
        if (writes == null) {
            return true;
        }
        for (int attempt = 1; ; attempt++) {
            Boolean kept = settled(map, key, value, value, attempt);
            if (kept != null) {
                return kept;
            }
        }
    }

    /** Every entry of {@code map}, copied from every member. */
    List<KeyValue> entries(String map) throws IOException {
        try {
            return maps.entries(map);
        } catch (LegioException e) {
            throw failure(e);
        }
    }

    /** Live entries of {@code map}, counted by every member. */
    long size(String map) throws IOException {
        try {
            return maps.size(map);
        } catch (LegioException e) {
            throw failure(e);
        }
    }

    /**
     * Applies {@code change} atomically: reads the entry, computes the next value, writes it only if
     * the entry did not change meanwhile, and starts over otherwise. Returning the very array it
     * was given (or {@code null} for {@code null}) means "no change".
     *
     * @return the value after the change
     */
    byte[] update(String map, String key, Change change) throws IOException {
        return apply(map, key, change)[1];
    }

    /** Like {@link #update}, returning the value the change replaced. */
    byte[] updateReturningPrevious(String map, String key, Change change) throws IOException {
        return apply(map, key, change)[0];
    }

    private byte[][] apply(String map, String key, Change change) throws IOException {
        byte[] current = get(map, key);
        while (true) {
            byte[] next = change.apply(current);
            if (next == current) {
                return new byte[][] {current, current};
            }
            if (swap(map, key, current, next)) {
                return new byte[][] {current, next};
            }
            byte[] after = get(map, key);
            if (Arrays.equals(after, next) && confirmedOrGone(map, key, next)) {
                return new byte[][] {current, next};
            }
            current = after;
        }
    }

    /**
     * Replaces {@code current} (null: absent) by {@code next} (null: removes); false if the entry
     * changed. When the answer is lost, true if the entry now holds {@code next}.
     */
    boolean swap(String map, String key, byte[] current, byte[] next) throws IOException {
        for (int attempt = 1; ; attempt++) {
            Boolean swapped = settled(map, key, current, next, attempt);
            if (swapped != null) {
                return swapped;
            }
            byte[] now = get(map, key);
            if (Arrays.equals(now, next)) {
                return confirmedOrGone(map, key, next);
            }
            if (writes == null || !Arrays.equals(now, current)) {
                return false;
            }
        }
    }

    private boolean confirmedOrGone(String map, String key, byte[] value) throws IOException {
        return value == null || confirm(map, key, value);
    }

    IOException failure(LegioException e) {
        return new IOException("File tree " + tree + ": " + e.getMessage(), e);
    }
}
