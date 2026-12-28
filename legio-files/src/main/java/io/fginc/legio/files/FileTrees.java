package io.fginc.legio.files;

import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceScheduler;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The file trees of one node, by name, and the cluster-wide list of their names.
 *
 * <p>Map names starting with {@link #MAP_PREFIX} are reserved: each tree uses seven maps under it,
 * and the map {@link #CATALOG} lists the trees that have been written to.
 */
public final class FileTrees {

    /** Map listing the names of the trees: name → creation time. */
    static final String CATALOG = BinaryMaps.namespace(LegioFiles.SERVICE);

    /** Prefix of the maps holding file trees. */
    public static final String MAP_PREFIX = CATALOG + "/";

    private final BinaryMaps maps;
    private final Clock clock;
    private final int blockSize;
    private final Supplier<String> ids;
    private final Namespace.Pause pause;
    private final Predicate<String> deduplicated;
    private final ConcurrentHashMap<String, FileTree> trees = new ConcurrentHashMap<>();

    /**
     * @param clock     dates files, leases and writer heartbeats
     * @param ids       unique ids for nodes, contents, moves and readers (random UUIDs)
     * @param scheduler    waits between two tries of a busy operation
     * @param deduplicated whether the tree of this name stores identical blocks once
     */
    public FileTrees(
            BinaryMaps maps,
            Clock clock,
            Supplier<String> ids,
            ServiceScheduler scheduler,
            Predicate<String> deduplicated) {
        this(maps, clock, ids, FileTree.DEFAULT_BLOCK_SIZE, deduplicated, duration -> {
            try {
                scheduler.sleep(duration);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("interrupted while waiting for the file tree");
            }
        });
    }

    /**
     * @param blockSize size of the blocks of the files this node writes; reads follow each file's own
     * @param pause     waits between two tries of a busy operation
     */
    FileTrees(
            BinaryMaps maps,
            Clock clock,
            Supplier<String> ids,
            int blockSize,
            Predicate<String> deduplicated,
            Namespace.Pause pause) {
        this.maps = Objects.requireNonNull(maps, "maps");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.ids = Objects.requireNonNull(ids, "ids");
        this.blockSize = blockSize;
        this.deduplicated = Objects.requireNonNull(deduplicated, "deduplicated");
        this.pause = Objects.requireNonNull(pause, "pause");
    }

    /** Deduplicated trees, with a pause that sleeps the calling thread. */
    FileTrees(BinaryMaps maps, Clock clock, Supplier<String> ids, int blockSize) {
        this(maps, clock, ids, blockSize, tree -> true, FileTree::sleep);
    }

    /**
     * The tree with this name, created on first use. A name is a non-empty path segment: no
     * {@code /}, not {@code .} nor {@code ..}.
     */
    public FileTree tree(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isEmpty() || name.contains("/") || name.equals(".") || name.equals("..") || name.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("A file tree name is one non-empty path segment: " + name);
        }
        return trees.computeIfAbsent(
                name,
                n -> new FileTree(n, maps, clock, ids, blockSize, deduplicated.test(n), pause, () -> register(n)));
    }

    /** Names of the trees written to by any member, sorted. Asks every member. */
    public List<String> names() {
        return maps.entries(CATALOG).stream()
                .map(kv -> new String(kv.key(), StandardCharsets.UTF_8))
                .sorted()
                .toList();
    }

    /** Adds the tree to the catalog once; sent again after a lost answer, which changes nothing here. */
    private void register(String name) {
        byte[] since = Long.toString(clock.millis()).getBytes(StandardCharsets.UTF_8);
        while (true) {
            try {
                maps.compareAndSet(null, CATALOG, name.getBytes(StandardCharsets.UTF_8), null, since);
                return;
            } catch (UnknownOutcomeException lost) {
                // a second putIfAbsent keeps the date of the first
            }
        }
    }
}
