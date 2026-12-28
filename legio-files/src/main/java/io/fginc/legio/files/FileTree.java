package io.fginc.legio.files;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.files.api.FileTreeStats;
import io.fginc.legio.spi.Clock;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * One named tree of files and directories, shared by the cluster and stored in seven maps.
 *
 * <ul>
 *   <li><b>meta</b>: node id → {@link FileEntry}: size, dates, and for a file its content.</li>
 *   <li><b>dirs</b>: directory node id → {@link DirectoryRecord}: its children by name. The root's id
 *       is {@value Namespace#ROOT}.</li>
 *   <li><b>moves</b>: move id → {@link MoveRecord}, while a move between two directories runs.</li>
 *   <li><b>contents</b>: content id → {@link ContentRecord}: state, nodes pointing to it, reader leases.</li>
 *   <li><b>manifests</b>: {@code <content id>:<index>} → the key of that block of the content in
 *       <b>blocks</b>.</li>
 *   <li><b>refs</b>: block hash → {@link BlockRef}: the contents using the block, its current
 *       generation.</li>
 *   <li><b>blocks</b>: {@code <hash>:<generation>} → up to {@code blockSize} bytes, replicated like any
 *       map entry.</li>
 * </ul>
 *
 * <p><b>Blocks are deduplicated</b> in a tree built with {@code deduplicated}: a block is named by
 * the SHA-256 of its bytes and stored once, whatever the number of files, versions or positions
 * holding it; its {@link BlockRef} counts its holders and the last one to leave deletes it.
 * Otherwise a hash of the content id and index is appended to the digest, so identical
 * blocks have their own storage and still carry a checksum in the manifest.
 *
 * <p><b>Names</b> are kept by {@link Namespace}: a path resolves from the root one directory record
 * at a time; listing a directory reads its record only; a move, of a file or of a whole directory,
 * is atomic and rewrites names only.
 *
 * <p><b>Writes are atomic.</b> A write stores its blocks under a fresh content id, then swaps the
 * file node's entry in one atomic map operation: readers see the previous content or the new one,
 * never part of it. Two writers of the same path both succeed; the later swap wins and the other
 * content is removed. <b>Reads pin their content</b> with a lease, so a replaced or deleted content
 * stays readable until its last reader closes (or its lease lapses, {@link #LEASE} without reading).
 *
 * <p>Unused blocks are removed as soon as their content is retired and unread. What a crash leaves
 * behind (a writer that died, a content or a node nobody points to, a move half done) is removed or
 * finished by {@link #sweep(Duration)}.
 */
public final class FileTree implements io.fginc.legio.files.api.FileEngine.Tree {
    @Override
    public String normalized(String path) {
        return normalize(path);
    }

    /** Size of the blocks a file is cut into. */
    public static final int DEFAULT_BLOCK_SIZE = 4 * 1024 * 1024;

    /** How long a reader pins a content without reading it. */
    static final Duration LEASE = Duration.ofMinutes(2);

    /** How often a writer tells the sweep it is alive. */
    static final Duration HEARTBEAT = Duration.ofMinutes(1);

    /** Default age after which {@link #sweep()} removes what a crash left behind. */
    public static final Duration DEFAULT_STALE_AFTER = Duration.ofMinutes(10);

    private static final int MAX_PATH_LENGTH = 4096;

    private final String name;
    private final TreeMaps maps;
    /** For what a published file needs: {@link TreeMaps#confirmed}. */
    private final TreeMaps confirmed;

    private final Namespace names;
    private final Clock clock;
    private final Supplier<String> ids;
    private final int blockSize;
    private final Runnable onFirstWrite;
    private final boolean deduplicated;
    private final String contentMap;
    private final String manifestMap;
    private final String refMap;
    private final String blockMap;
    private volatile boolean written;

    /**
     * @param deduplicated store identical blocks once
     * @param pause        waits between two tries of a busy operation (the move lock)
     * @param onFirstWrite called before this node's first write to the tree, until it succeeds once
     */
    FileTree(
            String name,
            BinaryMaps maps,
            Clock clock,
            Supplier<String> ids,
            int blockSize,
            boolean deduplicated,
            Namespace.Pause pause,
            Runnable onFirstWrite) {
        if (blockSize <= 0) {
            throw new IllegalArgumentException("blockSize must be positive: " + blockSize);
        }
        this.name = name;
        this.maps = new TreeMaps(name, maps);
        this.confirmed = this.maps.confirmed();
        this.clock = clock;
        this.ids = ids;
        this.blockSize = blockSize;
        this.deduplicated = deduplicated;
        this.onFirstWrite = onFirstWrite;
        String prefix = FileTrees.MAP_PREFIX + name + "/";
        this.names = new Namespace(this.maps, prefix, clock, ids, this::release, pause);
        this.contentMap = prefix + "contents";
        this.manifestMap = prefix + "manifests";
        this.refMap = prefix + "refs";
        this.blockMap = prefix + BinaryMaps.BLOCKS;
    }

    public String name() {
        return name;
    }

    // --- paths --------------------------------------------------------------------------------

    /**
     * The key of a path relative to the tree's root: segments separated by {@code /}, leading and
     * trailing {@code /} ignored, {@code ""} for the root.
     *
     * @throws InvalidPathException on an empty segment, {@code .}, {@code ..} or a NUL character
     */
    public static String normalize(String path) {
        String p = path;
        while (p.startsWith("/")) {
            p = p.substring(1);
        }
        while (p.endsWith("/")) {
            p = p.substring(0, p.length() - 1);
        }
        if (p.length() > MAX_PATH_LENGTH) {
            throw new InvalidPathException(path, "longer than " + MAX_PATH_LENGTH + " characters");
        }
        if (p.isEmpty()) {
            return p;
        }
        for (String segment : p.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..") || segment.indexOf('\0') >= 0) {
                throw new InvalidPathException(path, "segments must be non-empty names other than . and ..");
            }
        }
        return p;
    }

    static String parentOf(String key) {
        int slash = key.lastIndexOf('/');
        return slash < 0 ? "" : key.substring(0, slash);
    }

    static String display(String key) {
        return "/" + key;
    }

    // --- reading the tree ---------------------------------------------------------------------

    /** The entry at {@code path}, or {@code null}. */
    FileEntry entry(String path) throws IOException {
        return names.entry(normalize(path));
    }

    /** Attributes of the file or directory at {@code path}. */
    public BasicFileAttributes attributes(String path) throws IOException {
        return existing(path);
    }

    private FileEntry existing(String path) throws IOException {
        FileEntry e = entry(path);
        if (e == null) {
            throw new NoSuchFileException(display(normalize(path)));
        }
        return e;
    }

    public boolean exists(String path) throws IOException {
        return entry(path) != null;
    }

    /**
     * Names of the entries directly inside {@code directory}, sorted. Reads the directory's record
     * only (one read per level of the path), whatever the size of the tree.
     */
    public List<String> list(String directory) throws IOException {
        return names.list(normalize(directory));
    }

    // --- changing the tree --------------------------------------------------------------------

    /** Creates an empty directory; its parent must exist. */
    public void createDirectory(String path) throws IOException {
        String key = normalize(path);
        if (key.isEmpty()) {
            throw new FileAlreadyExistsException("/");
        }
        firstWrite();
        names.createDirectory(key);
    }

    /** Creates the directory and its missing parents; nothing if it already is a directory. */
    public void createDirectories(String path) throws IOException {
        String key = normalize(path);
        if (key.isEmpty()) {
            return;
        }
        FileEntry e = entry(key);
        if (e != null) {
            if (!e.directory()) {
                throw new FileAlreadyExistsException(display(key), null, "not a directory");
            }
            return;
        }
        createDirectories(parentOf(key));
        try {
            createDirectory(key);
        } catch (FileAlreadyExistsException raced) {
            if (!existing(key).directory()) {
                throw raced;
            }
        }
    }

    /** Sets the times of a file or directory; {@code null} keeps the current value. */
    public void setTimes(String path, Long created, Long modified) throws IOException {
        String key = normalize(path);
        if (!key.isEmpty()) {
            names.setTimes(key, created, modified);
        }
    }

    /**
     * Deletes a file, or an empty directory.
     *
     * @return false if nothing was there
     */
    public boolean delete(String path) throws IOException {
        String key = normalize(path);
        if (key.isEmpty()) {
            throw new FileSystemException("/", null, "the root of a file tree cannot be deleted");
        }
        return names.delete(key);
    }

    /**
     * Moves a file or a directory with everything inside, atomically: readers see it at
     * {@code source} until one instant and at {@code target} after it, never at both nor at neither.
     * The node keeps its attributes and content: no block is copied, nothing below a directory is
     * rewritten.
     *
     * @param replace replace a file or an empty directory at {@code target}
     */
    public void move(String source, String target, boolean replace) throws IOException {
        String from = normalize(source);
        String to = normalize(target);
        if (from.isEmpty() || to.isEmpty()) {
            throw new FileSystemException(display(from), display(to), "the root of a file tree cannot be moved");
        }
        if (from.equals(to)) {
            existing(from);
            return;
        }
        if (to.startsWith(from + "/")) {
            throw new FileSystemException(display(from), display(to), "cannot move a directory into itself");
        }
        names.move(from, to, replace);
    }

    // --- streams ------------------------------------------------------------------------------

    /**
     * Opens the file for reading. The channel pins the content current at this call: it keeps
     * reading it even if the file is replaced, moved or deleted meanwhile.
     */
    public BlockReader openRead(String path) throws IOException {
        String key = normalize(path);
        String reader = ids.get();
        for (int attempt = 0; ; attempt++) {
            FileEntry e = names.entry(key);
            if (e == null) {
                throw new NoSuchFileException(display(key));
            }
            if (e.directory()) {
                throw new FileSystemException(display(key), null, "is a directory");
            }
            if (lease(e.contentId(), reader, false)) {
                return new BlockReader(this, display(key), e, reader);
            }
            if (attempt >= 100) {
                throw new FileSystemException(display(key), null, "replaced too often to be read");
            }
        }
    }

    /**
     * Opens the file for writing. Nothing is visible until {@link BlockWriter#close()} publishes the
     * whole content at once, replacing the previous one; {@link BlockWriter#abort()} drops it.
     *
     * @param createNew fail if the file exists (checked again when publishing)
     * @param create    create the file if missing; otherwise it must exist
     */
    public BlockWriter openWrite(String path, boolean createNew, boolean create) throws IOException {
        String key = normalize(path);
        if (key.isEmpty()) {
            throw new FileSystemException("/", null, "is a directory");
        }
        FileEntry e = names.entry(key);
        if (e != null && e.directory()) {
            throw new FileSystemException(display(key), null, "is a directory");
        }
        if (e != null && createNew) {
            throw new FileAlreadyExistsException(display(key));
        }
        if (e == null && !create) {
            throw new NoSuchFileException(display(key));
        }
        names.directory(parentOf(key));
        firstWrite();
        String contentId = ids.get();
        maps.set(contentMap, contentId, ContentRecord.writing(clock.millis(), 0).encode());
        return new BlockWriter(this, key, contentId, createNew, create);
    }

    /**
     * Writes everything {@code content} gives, then publishes it at once. If reading {@code content}
     * fails, nothing is published and the blocks already stored are removed.
     *
     * @return the file size
     */
    public long write(String path, InputStream content, boolean createNew) throws IOException {
        BlockWriter writer = openWrite(path, createNew, true);
        try {
            byte[] buffer = new byte[64 * 1024];
            int n;
            while ((n = content.read(buffer)) >= 0) {
                writer.write(ByteBuffer.wrap(buffer, 0, n));
            }
        } catch (IOException | RuntimeException failed) {
            writer.abort();
            throw failed;
        }
        writer.close();
        return writer.position();
    }

    // --- what the streams call ----------------------------------------------------------------

    int blockSize() {
        return blockSize;
    }

    long millis() {
        return clock.millis();
    }

    /**
     * Block {@code index} of a content, from its primary; when the primary has no readable copy
     * (it dropped a damaged one, or lost it), from every copy, which also repairs the primary.
     * {@code null} when no copy has it.
     *
     * @param expected the length the block must have
     */
    byte[] readBlock(String contentId, int index, long expected) throws IOException {
        byte[] pointer = maps.get(manifestMap, manifestKey(contentId, index));
        if (pointer == null) {
            return null;
        }
        String key = new String(pointer, StandardCharsets.UTF_8);
        byte[] bytes = maps.get(blockMap, key);
        if (matches(key, bytes, expected)) {
            return bytes;
        }
        boolean damaged = bytes != null;
        for (Consistency level : List.of(Consistency.ALL, Consistency.QUORUM)) {
            try {
                bytes = maps.get(level, blockMap, key);
                damaged |= bytes != null;
                if (matches(key, bytes, expected)) {
                    return bytes;
                }
            } catch (IOException unavailable) {
                // a copy is down: fewer copies may still answer
            }
        }
        if (damaged) throw new FileSystemException(name, null, "length or checksum mismatch for block " + index);
        return null;
    }

    private static boolean matches(String key, byte[] bytes, long expected) {
        if (bytes == null || bytes.length != expected) return false;
        String digest = hash(bytes);
        return key.startsWith(digest + ":") || key.startsWith(digest + "-");
    }

    /**
     * Stores block {@code index} of a content: registers the content as a holder of the block's
     * hash, stores the bytes unless a holder already did, then records the block's key in the
     * content's manifest. A crash in between leaves a holder without manifest entry, which the
     * sweep removes once its content is gone.
     */
    void storeBlock(String contentId, int index, byte[] bytes) throws IOException {
        // Even an unshared block binds the bytes to the manifest. The suffix prevents deduplication.
        String digest = hash(bytes);
        String hash =
                deduplicated ? digest : digest + "-" + hash((contentId + ":" + index).getBytes(StandardCharsets.UTF_8));
        long now = clock.millis();
        BlockRef ref = BlockRef.decode(confirmed.update(
                refMap, hash, current -> refChanged(current, r -> r.withHolder(contentId, now), BlockRef.empty())));
        String key = ref.key(hash);
        try {
            if (!ref.stored()) {
                confirmed.set(blockMap, key, bytes);
                long generation = ref.generation();
                confirmed.update(refMap, hash, current -> refChanged(current, r -> r.storedAt(generation), null));
            }
            confirmed.set(manifestMap, manifestKey(contentId, index), key.getBytes(StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException failed) {
            // No manifest entry may lead to the block, stored on some copies perhaps: free it now.
            try {
                releaseHolder(hash, contentId);
            } catch (IOException | RuntimeException left) {
                failed.addSuppressed(left); // the sweep will
            }
            throw failed;
        }
    }

    /** {@code contentId} no longer uses the block, which goes with its last holder. */
    private void releaseHolder(String hash, String contentId) throws IOException {
        byte[] after = maps.update(refMap, hash, current -> refChanged(current, r -> r.withoutHolder(contentId), null));
        if (after != null) {
            purge(hash, after);
        }
    }

    /** Tells the sweep the writer is alive. False if its content was swept meanwhile. */
    boolean heartbeat(String contentId, int blockCount) throws IOException {
        long now = clock.millis();
        byte[] after = maps.update(contentMap, contentId, current -> {
            if (current == null) {
                return null;
            }
            ContentRecord r = ContentRecord.decode(current);
            return r.state() == ContentRecord.State.WRITING
                    ? r.heartbeat(now, blockCount).encode()
                    : current;
        });
        return after != null && ContentRecord.decode(after).state() == ContentRecord.State.WRITING;
    }

    /**
     * Publishes a written content at {@code key}: the content becomes live, the file node is linked
     * to it, then the node's entry is swapped in one operation (a new node is created and named for
     * a new file), then the content it replaced is released.
     */
    void commit(String key, String contentId, long size, int blockCount, boolean createNew, boolean create)
            throws IOException {
        long now = clock.millis();
        byte[] record = confirmed.update(contentMap, contentId, current -> {
            if (current == null || ContentRecord.decode(current).state() != ContentRecord.State.WRITING) {
                return current; // swept (nothing to change), or committed by this very call
            }
            return ContentRecord.decode(current).committed(now, blockCount).encode();
        });
        if (record == null || ContentRecord.decode(record).state() != ContentRecord.State.LIVE) {
            throw new FileSystemException(
                    display(key), null, "write abandoned: silent for longer than the sweep's stale delay");
        }
        String[] node = {null};
        FileEntry previous;
        try {
            previous = names.publish(key, createNew, create, new Namespace.Publication() {
                @Override
                public FileEntry entry(String target, FileEntry existing) throws IOException {
                    if (!link(contentId, target)) {
                        throw new FileSystemException(display(key), null, "write abandoned: content swept");
                    }
                    node[0] = target;
                    return existing == null
                            ? FileEntry.file(size, now, now, contentId, blockSize, blockCount, now)
                            : FileEntry.file(
                                    size,
                                    existing.created(),
                                    now,
                                    contentId,
                                    blockSize,
                                    blockCount,
                                    existing.touched());
                }

                @Override
                public void dropped(String target) throws IOException {
                    unlink(contentId, target);
                }
            });
        } catch (Namespace.UnsettledException unsettled) {
            throw unsettled; // the file may point to the content: the sweep removes it if nothing does
        } catch (IOException | RuntimeException failed) {
            abort(contentId);
            throw failed;
        }
        if (previous != null && !previous.contentId().equals(contentId)) {
            release(previous.contentId(), node[0]);
        }
    }

    /** Drops a content never published. */
    void abort(String contentId) throws IOException {
        long now = clock.millis();
        byte[] after = maps.update(
                contentMap,
                contentId,
                current -> current == null
                        ? null
                        : ContentRecord.decode(current).retired(now).encode());
        if (after != null) {
            removeIfUnused(contentId);
        }
    }

    /**
     * Takes or renews {@code reader}'s lease on a content.
     *
     * @param renew true: the reader already holds a lease, which is renewed even on a retired content
     * @return false if the content is no longer live and, when renewing, the lease lapsed
     */
    boolean lease(String contentId, String reader, boolean renew) throws IOException {
        long now = clock.millis();
        long expiresAt = now + LEASE.toMillis();
        byte[] after = maps.update(contentMap, contentId, current -> {
            if (current == null) {
                return null;
            }
            ContentRecord r = ContentRecord.decode(current);
            boolean held = r.liveLeases(now).stream().anyMatch(l -> l.reader().equals(reader));
            boolean allowed = r.state() == ContentRecord.State.LIVE || (renew && held);
            return allowed ? r.leased(reader, expiresAt, now).encode() : current;
        });
        return after != null
                && ContentRecord.decode(after).leases().stream()
                        .anyMatch(l -> l.reader().equals(reader) && l.expiresAt() == expiresAt);
    }

    /** Ends {@code reader}'s lease; removes the content if it was its last reader after retirement. */
    void unlease(String contentId, String reader) throws IOException {
        long now = clock.millis();
        byte[] after = maps.update(
                contentMap,
                contentId,
                current -> current == null
                        ? null
                        : ContentRecord.decode(current).released(reader, now).encode());
        if (after != null && ContentRecord.decode(after).removable(now)) {
            removeIfUnused(contentId);
        }
    }

    // --- content life -------------------------------------------------------------------------

    /** Adds {@code node} to a live content's nodes. False if the content is no longer live. */
    private boolean link(String contentId, String node) throws IOException {
        long now = clock.millis();
        byte[] after = confirmed.update(contentMap, contentId, current -> {
            if (current == null || ContentRecord.decode(current).state() != ContentRecord.State.LIVE) {
                return current;
            }
            return changed(current, r -> r.withNode(node, now));
        });
        return after != null && ContentRecord.decode(after).state() == ContentRecord.State.LIVE;
    }

    /** {@code node} was linked to a content it will not hold after all. */
    private void unlink(String contentId, String node) throws IOException {
        long now = clock.millis();
        maps.update(
                contentMap,
                contentId,
                current -> current == null ? null : changed(current, r -> r.withoutNodeKept(node, now)));
    }

    /** {@code node} no longer points to the content; removes it if nothing points to it nor reads it. */
    private void release(String contentId, String node) throws IOException {
        long now = clock.millis();
        byte[] after = maps.update(
                contentMap,
                contentId,
                current -> current == null ? null : changed(current, r -> r.withoutNode(node, now)));
        if (after != null && ContentRecord.decode(after).removable(now)) {
            removeIfUnused(contentId);
        }
    }

    /**
     * Removes a retired, unread content: releases its blocks, then its record, so that a crash in
     * between leaves a record the sweep finds again. Manifest entries past the recorded count (a
     * writer that died between storing a block and its heartbeat) are released last first, so that
     * a crash among them still leaves them reachable from the count.
     */
    private void removeIfUnused(String contentId) throws IOException {
        byte[] current = maps.get(contentMap, contentId);
        if (current == null) {
            return;
        }
        ContentRecord r = ContentRecord.decode(current);
        if (!r.removable(clock.millis())) {
            return;
        }
        int end = r.blockCount();
        while (maps.get(manifestMap, manifestKey(contentId, end)) != null) {
            end++;
        }
        for (int i = end - 1; i >= 0; i--) {
            releaseBlock(contentId, i);
        }
        maps.swap(contentMap, contentId, current, null);
    }

    /** {@code contentId} no longer uses its block {@code index}: the block goes with its last holder. */
    private void releaseBlock(String contentId, int index) throws IOException {
        String entry = manifestKey(contentId, index);
        byte[] pointer = maps.get(manifestMap, entry);
        if (pointer == null) {
            return;
        }
        String key = new String(pointer, StandardCharsets.UTF_8);
        releaseHolder(key.substring(0, key.lastIndexOf(':')), contentId);
        maps.delete(manifestMap, entry);
    }

    /**
     * Deletes the dead generations of a block on every copy at once ({@link Consistency#ALL}): the
     * primary first takes the block back from a copy that holds it when it lost its own (a damaged
     * or lost block on disk), so no copy outlives the deletion. Then removes the record if nobody
     * uses the block any more. A generation a copy did not answer for stays dead: the next sweep
     * deletes it again.
     */
    private void purge(String hash, byte[] record) throws IOException {
        byte[] current = record;
        for (long generation : BlockRef.decode(record).dead()) {
            if (!deleteEverywhere(BlockRef.key(hash, generation))) {
                continue;
            }
            current = maps.update(refMap, hash, c -> refChanged(c, r -> r.withoutDead(generation), null));
            if (current == null) {
                return;
            }
        }
        if (BlockRef.decode(current).removable()) {
            maps.swap(refMap, hash, current, null);
        }
    }

    /** Deletes a block on every copy; false if a copy did not answer (deleted on the others). */
    private boolean deleteEverywhere(String key) throws IOException {
        try {
            maps.delete(Consistency.ALL, blockMap, key);
            return true;
        } catch (IOException unavailable) {
            maps.delete(blockMap, key);
            return false;
        }
    }

    /**
     * Repairs what crashes left behind, and returns how many contents went:
     * <ul>
     *   <li>moves unchanged for {@code staleAfter} are completed or undone, directories a dead delete
     *       closed are reopened, and nodes that no name points to are removed (a node died between
     *       two steps of a create, delete or move); see {@link Namespace#repair};</li>
     *   <li>contents whose writer has been silent for {@code staleAfter} (it died, or its stream was
     *       never closed);</li>
     *   <li>live contents unchanged for {@code staleAfter} that no node points to any more;</li>
     *   <li>retired contents whose readers' leases all lapsed (a reader died);</li>
     *   <li>block holders registered for {@code staleAfter} whose content is gone (a writer died
     *       between storing a block and recording it), manifest entries of contents that are gone,
     *       and dead block generations a deleter left behind.</li>
     * </ul>
     * Reads the moves, dirs, meta, contents, refs and manifests maps of every member (the last two
     * hold one small entry per stored block and per block of each content), then a few single entries
     * (and walks the directories only when a scan finds an unlinked node): run it now and then (once
     * an hour is plenty), from one node or several. {@code staleAfter} must exceed the longest pause
     * between two blocks of a write, or between two steps of any operation, and the clock difference
     * between nodes.
     */
    public int sweep(Duration staleAfter) throws IOException {
        names.repair(staleAfter);
        long now = clock.millis();
        long stale = staleAfter.toMillis();
        int removed = 0;
        for (KeyValue kv : maps.entries(contentMap)) {
            String contentId = new String(kv.key(), StandardCharsets.UTF_8);
            ContentRecord r = ContentRecord.decode(kv.value());
            ContentRecord next = r;
            if (now - r.since() > stale) {
                if (r.state() == ContentRecord.State.WRITING) {
                    next = r.retired(now);
                } else if (r.state() == ContentRecord.State.LIVE) {
                    next = r.withNodes(nodesPointingTo(contentId, r.nodes()), now);
                }
            }
            if (next != r && !maps.swap(contentMap, contentId, kv.value(), next.encode())) {
                continue; // changed meanwhile: someone is using it
            }
            if (next.removable(now)) {
                removeIfUnused(contentId);
                removed++;
            }
        }
        sweepBlocks(now, stale);
        return removed;
    }

    /** Removes holders and manifest entries of contents that are gone, and deletes dead generations. */
    private void sweepBlocks(long now, long stale) throws IOException {
        Map<String, Boolean> gone = new HashMap<>();
        for (KeyValue kv : maps.entries(refMap)) {
            String hash = new String(kv.key(), StandardCharsets.UTF_8);
            byte[] current = kv.value();
            for (BlockRef.Holder h : BlockRef.decode(current).holders()) {
                if (current != null && now - h.since() > stale && gone(h.content(), gone)) {
                    current = maps.update(refMap, hash, c -> refChanged(c, r -> r.withoutHolder(h.content()), null));
                }
            }
            if (current != null) {
                BlockRef r = BlockRef.decode(current);
                if (!r.dead().isEmpty() || r.removable()) {
                    purge(hash, current);
                }
            }
        }
        for (KeyValue kv : maps.entries(manifestMap)) {
            String entry = new String(kv.key(), StandardCharsets.UTF_8);
            if (gone(entry.substring(0, entry.lastIndexOf(':')), gone)) {
                // Its holder, if any, is left to the refs pass above, which waits for staleAfter.
                maps.swap(manifestMap, entry, kv.value(), null);
            }
        }
    }

    /** Whether a content's record is gone, asked once per sweep. */
    private boolean gone(String contentId, Map<String, Boolean> known) throws IOException {
        Boolean cached = known.get(contentId);
        if (cached == null) {
            cached = maps.get(contentMap, contentId) == null;
            known.put(contentId, cached);
        }
        return cached;
    }

    /**
     * How the tree's blocks are stored, from a scan of its refs on every member and a count of its
     * manifest entries: costs one read of every block reference, like the blocks pass of a sweep.
     */
    public FileTreeStats stats() throws IOException {
        long stored = 0;
        long shared = 0;
        long pending = 0;
        for (KeyValue kv : maps.entries(refMap)) {
            BlockRef r = BlockRef.decode(kv.value());
            if (r.stored()) {
                stored++;
                shared += r.holders().size() > 1 ? 1 : 0;
            }
            pending += r.dead().size();
        }
        return new FileTreeStats(maps.size(manifestMap), stored, shared, pending);
    }

    /** Same as {@link #sweep(Duration)} with {@link #DEFAULT_STALE_AFTER}. */
    public int sweep() throws IOException {
        return sweep(DEFAULT_STALE_AFTER);
    }

    /** Those of {@code nodes} whose entry still points to the content: asked one by one, never scanned. */
    private List<String> nodesPointingTo(String contentId, List<String> nodes) throws IOException {
        List<String> kept = new ArrayList<>();
        for (String node : nodes) {
            byte[] raw = maps.get(names.metaMap(), node);
            if (raw != null && contentId.equals(FileEntry.decode(raw).contentId())) {
                kept.add(node);
            }
        }
        return kept;
    }

    // --- helpers ------------------------------------------------------------------------------

    private void firstWrite() throws IOException {
        if (!written) {
            try {
                onFirstWrite.run();
            } catch (io.fginc.legio.api.LegioException e) {
                throw maps.failure(e);
            }
            written = true;
        }
    }

    private static String manifestKey(String contentId, int index) {
        return contentId + ":" + index;
    }

    /** Hex SHA-256 of {@code bytes}: the name of a block. */
    static String hash(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every Java platform has SHA-256", e);
        }
    }

    /**
     * The encoded ref after {@code change}, or {@code current} itself when it changes nothing.
     *
     * @param absent the ref to change when there is none; {@code null}: leave the entry absent
     */
    private static byte[] refChanged(byte[] current, UnaryOperator<BlockRef> change, BlockRef absent) {
        if (current == null && absent == null) {
            return null;
        }
        BlockRef before = current == null ? absent : BlockRef.decode(current);
        BlockRef after = change.apply(before);
        return after == before && current != null ? current : after.encode();
    }

    /** The encoded record after {@code change}, or {@code current} itself when it changes nothing. */
    private static byte[] changed(byte[] current, UnaryOperator<ContentRecord> change) {
        ContentRecord before = ContentRecord.decode(current);
        ContentRecord after = change.apply(before);
        return after == before ? current : after.encode();
    }

    /** A {@link Namespace.Pause} sleeping the calling thread. */
    static void sleep(Duration duration) throws IOException {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted while waiting for the file tree");
        }
    }
}
