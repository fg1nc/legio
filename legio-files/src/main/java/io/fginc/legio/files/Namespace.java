package io.fginc.legio.files;

import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.files.DirectoryRecord.Child;
import io.fginc.legio.spi.Clock;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * The names of one file tree: which node (file or directory) each path designates.
 *
 * <p>Every node has an id. Its attributes are in the <b>meta</b> map under that id
 * ({@link FileEntry}); a directory's children are in the <b>dirs</b> map under the directory's id
 * ({@link DirectoryRecord}: name → child node). The root's id is {@value #ROOT}. A path resolves one
 * directory at a time from the root, one read per level. Names and paths appear only inside values:
 * in an encrypted tree they are sealed like the rest, and keys are random ids.
 *
 * <p><b>Invariant.</b> A node exists exactly when its parent's record names it: creating writes the
 * node first and links its name last; deleting unlinks the name first and removes the node after. A
 * crash in between leaves an unlinked node that nobody can reach; {@link #repair} removes it. Hence
 * listing a directory is reading its record, never a scan, and never shows a name that does not
 * resolve. A directory is <em>closed</em> (empty, no new child) before it is unlinked, so no child
 * can be created in a directory being deleted.
 *
 * <p><b>Moves.</b> A rename inside one directory is one compare-and-set on its record. A move
 * between two directories marks the source name and the target name with the move's id, then
 * commits with one compare-and-set on its {@link MoveRecord}: before it, every reader sees the source;
 * after it, the target, whatever the size of a moved directory, since the move rewrites names and
 * never the nodes below. The marks are cleared afterwards, by the mover or by whoever meets them.
 * Moves of directories between two directories take the tree's move lock, so that two of them cannot
 * put two directories inside each other.
 *
 * <p>Concurrency: every change is a compare-and-set retried on contention; an operation that finds
 * a move in its way finishes it if it committed, or aborts it otherwise, then tries again.
 */
final class Namespace {

    /** Id of the root directory. Other nodes have random ids. */
    static final String ROOT = "root";

    /** Attributes of the root, which has no entry. */
    static final FileEntry ROOT_ENTRY = FileEntry.directory(0);

    private static final int MAX_ATTEMPTS = 100;

    private static final System.Logger LOG = System.getLogger(Namespace.class.getName());

    /** Releases a file node's content once the node is gone. */
    @FunctionalInterface
    interface Releaser {
        void release(String contentId, String node) throws IOException;
    }

    /** Waits a little before trying again; a pause that is interrupted throws. */
    @FunctionalInterface
    interface Pause {
        void pause(Duration duration) throws IOException;
    }

    /** How a write publishes a file's new entry. */
    interface Publication {
        /**
         * The entry to store for {@code node}, called before it is stored.
         *
         * @param existing the file's current entry, {@code null} for a new file
         */
        FileEntry entry(String node, FileEntry existing) throws IOException;

        /** {@code node}, given to {@link #entry} before, will not hold the entry after all. */
        void dropped(String node) throws IOException;
    }

    /** A visible name: the directory holding it, the child it names, and the child's attributes. */
    record Found(String parent, String name, Child child, FileEntry entry) {}

    private final TreeMaps maps;
    /** For what a published file needs: {@link TreeMaps#confirmed}. */
    private final TreeMaps confirmed;

    private final Clock clock;
    private final Supplier<String> ids;
    private final Releaser releaser;
    private final Pause pause;
    private final String metaMap;
    private final String dirMap;
    private final String moveMap;
    private final MoveLock lock;

    Namespace(TreeMaps maps, String prefix, Clock clock, Supplier<String> ids, Releaser releaser, Pause pause) {
        this.maps = maps;
        this.confirmed = maps.confirmed();
        this.clock = clock;
        this.ids = ids;
        this.releaser = releaser;
        this.pause = pause;
        this.metaMap = prefix + "meta";
        this.dirMap = prefix + "dirs";
        this.moveMap = prefix + "moves";
        this.lock = new MoveLock(maps, moveMap, clock, pause, id -> settle(id, null, null));
    }

    /** Name of the map holding the nodes' entries. */
    String metaMap() {
        return metaMap;
    }

    // --- reading ------------------------------------------------------------------------------

    /** The file or directory at {@code key} (not the root), or {@code null}. */
    Found find(String key) throws IOException {
        int slash = key.lastIndexOf('/');
        String dir = slash < 0 ? ROOT : directoryOrNull(key.substring(0, slash));
        if (dir == null) {
            return null;
        }
        String name = key.substring(slash + 1);
        SortedMap<String, Child> children = visible(dir);
        Child c = children == null ? null : children.get(name);
        if (c == null) {
            return null;
        }
        byte[] raw = maps.get(metaMap, c.node());
        return raw == null ? null : new Found(dir, name, c, FileEntry.decode(raw));
    }

    /** The entry of {@code key}; the root's for {@code ""}; {@code null} if nothing is there. */
    FileEntry entry(String key) throws IOException {
        if (key.isEmpty()) {
            return ROOT_ENTRY;
        }
        Found f = find(key);
        return f == null ? null : f.entry();
    }

    /**
     * The id of the directory at {@code key}.
     *
     * @throws NoSuchFileException   if nothing is there
     * @throws NotDirectoryException if a file is there
     */
    String directory(String key) throws IOException {
        if (key.isEmpty()) {
            return ROOT;
        }
        String dir = ROOT;
        int start = 0;
        while (true) {
            int slash = key.indexOf('/', start);
            String name = slash < 0 ? key.substring(start) : key.substring(start, slash);
            SortedMap<String, Child> children = visible(dir);
            Child c = children == null ? null : children.get(name);
            if (c == null) {
                throw new NoSuchFileException(FileTree.display(key));
            }
            if (!c.directory()) {
                if (slash < 0) {
                    throw new NotDirectoryException(FileTree.display(key));
                }
                throw new NoSuchFileException(FileTree.display(key));
            }
            if (slash < 0) {
                return c.node();
            }
            dir = c.node();
            start = slash + 1;
        }
    }

    private String directoryOrNull(String key) throws IOException {
        try {
            return directory(key);
        } catch (NoSuchFileException | NotDirectoryException absent) {
            return null;
        }
    }

    /** Names directly inside the directory at {@code key}, sorted: one read of its record. */
    List<String> list(String key) throws IOException {
        String dir = directory(key);
        SortedMap<String, Child> children = visible(dir);
        if (children == null) {
            throw new NoSuchFileException(FileTree.display(key));
        }
        return new ArrayList<>(children.keySet());
    }

    /** The record of a directory: the root's is empty until its first child; {@code null} for a removed one. */
    private DirectoryRecord record(String dir) throws IOException {
        return decodeRecord(dir, maps.get(dirMap, dir));
    }

    private static DirectoryRecord decodeRecord(String dir, byte[] raw) {
        return raw != null ? DirectoryRecord.decode(raw) : ROOT.equals(dir) ? DirectoryRecord.EMPTY : null;
    }

    /**
     * The children readers see in {@code dir}, the marks of moves resolved by their move records;
     * {@code null} if the directory has no record.
     */
    private SortedMap<String, Child> visible(String dir) throws IOException {
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            DirectoryRecord r = record(dir);
            if (r == null) {
                return null;
            }
            if (!r.hasMoves()) {
                return r.children();
            }
            Map<String, MoveRecord.State> states = new HashMap<>();
            boolean missing = false;
            for (Child c : r.children().values()) {
                if (c.moving() && !states.containsKey(c.move())) {
                    MoveRecord m = moveRecord(c.move());
                    states.put(c.move(), m == null ? null : m.state());
                    missing |= m == null;
                }
            }
            // A move record goes once its marks are cleared: a mark still there after it is gone
            // belongs to a move that never committed. Otherwise the move ended meanwhile.
            if (missing && !r.equals(record(dir))) {
                continue;
            }
            SortedMap<String, Child> out = new TreeMap<>();
            for (Map.Entry<String, Child> e : r.children().entrySet()) {
                Child c = e.getValue();
                Child v = c.visible(c.moving() && states.get(c.move()) == MoveRecord.State.COMMITTED);
                if (v != null) {
                    out.put(e.getKey(), v);
                }
            }
            return out;
        }
        throw new FileSystemException(dir, null, "directory changed too often to be read");
    }

    private MoveRecord moveRecord(String id) throws IOException {
        byte[] raw = maps.get(moveMap, id);
        return raw == null ? null : MoveRecord.decode(raw);
    }

    // --- creating -----------------------------------------------------------------------------

    /** Creates an empty directory at {@code key}; its parent must exist. */
    void createDirectory(String key) throws IOException {
        String parent = directory(FileTree.parentOf(key));
        String node = ids.get();
        try {
            confirmed.putIfAbsent(
                    metaMap, node, FileEntry.directory(clock.millis()).encode());
            confirmed.putIfAbsent(dirMap, node, DirectoryRecord.EMPTY.encode());
            retrying(key, () -> {
                link(parent, nameOf(key), Child.of(node, true), key);
                return null;
            });
        } catch (UnsettledException unsettled) {
            throw unsettled; // the name may point to the node
        } catch (IOException | RuntimeException failed) {
            maps.delete(dirMap, node);
            maps.delete(metaMap, node);
            throw failed;
        }
    }

    /**
     * Publishes a file's entry at {@code key}: replaces the entry of the file there, or creates a new
     * file node and links it.
     *
     * @param createNew fail if a file is there
     * @param create    create the file if missing
     * @return the entry replaced, {@code null} for a new file
     */
    FileEntry publish(String key, boolean createNew, boolean create, Publication publication) throws IOException {
        String parentKey = FileTree.parentOf(key);
        String name = nameOf(key);
        return retrying(key, () -> {
            String parent = directory(parentKey);
            SortedMap<String, Child> children = visible(parent);
            if (children == null) {
                throw new NoSuchFileException(FileTree.display(parentKey));
            }
            Child c = children.get(name);
            if (c != null) {
                if (c.directory()) {
                    throw new FileSystemException(FileTree.display(key), null, "is a directory");
                }
                if (createNew) {
                    throw new FileAlreadyExistsException(FileTree.display(key));
                }
                byte[] raw = maps.get(metaMap, c.node());
                if (raw == null) {
                    throw new Retry(); // deleted meanwhile
                }
                FileEntry existing = FileEntry.decode(raw);
                byte[] next = publication.entry(c.node(), existing).encode();
                if (!replaceEntry(c.node(), raw, next)) {
                    throw new Retry(); // another writer swapped first: on top of theirs
                }
                return existing;
            }
            if (!create) {
                throw new NoSuchFileException(FileTree.display(key));
            }
            String node = ids.get();
            try {
                confirmed.putIfAbsent(
                        metaMap, node, publication.entry(node, null).encode());
                link(parent, name, Child.of(node, false), key);
            } catch (UnsettledException unsettled) {
                throw unsettled;
            } catch (IOException | RuntimeException failed) {
                maps.delete(metaMap, node);
                publication.dropped(node);
                if (failed instanceof FileAlreadyExistsException && !createNew) {
                    throw new Retry(); // created meanwhile: replace it
                }
                throw failed;
            }
            return null;
        });
    }

    /** Swaps a file's entry on every copy, or puts the previous one back; false if another writer was first. */
    private boolean replaceEntry(String node, byte[] current, byte[] next) throws IOException {
        try {
            return confirmed.swap(metaMap, node, current, next);
        } catch (IOException failed) {
            undo(failed, () -> maps.swap(metaMap, node, next, current));
            throw failed;
        }
    }

    /** Takes back a change that not every copy confirmed. */
    private static void undo(IOException failed, Undo change) throws UnsettledException {
        try {
            change.run();
        } catch (IOException | RuntimeException again) {
            failed.addSuppressed(again);
            throw new UnsettledException(failed);
        }
    }

    @FunctionalInterface
    private interface Undo {
        void run() throws IOException;
    }

    /**
     * A change that not every copy confirmed, and that could not be taken back either: it may be
     * visible. What it points to must stay.
     */
    static final class UnsettledException extends IOException {
        private static final long serialVersionUID = 1L;

        UnsettledException(IOException cause) {
            super("Not confirmed by every copy, and possibly visible: " + cause.getMessage(), cause);
        }
    }

    /** Adds {@code name} → {@code child} to {@code parent}'s record on every copy, or leaves it out. */
    private void link(String parent, String name, Child child, String key) throws IOException {
        try {
            addChild(parent, name, child, key);
        } catch (Retry | FileSystemException nothingWritten) {
            throw nothingWritten;
        } catch (IOException failed) {
            undo(
                    failed,
                    () -> changeRecord(
                            maps,
                            parent,
                            cur -> cur != null && child.equals(cur.children().get(name)) ? cur.without(name) : cur));
            throw failed;
        }
    }

    private void addChild(String parent, String name, Child child, String key) throws IOException {
        changeRecord(confirmed, parent, cur -> {
            if (cur == null) {
                throw new NoSuchFileException(FileTree.display(FileTree.parentOf(key)));
            }
            if (cur.closed()) {
                throw Retry.closed(parent); // being deleted or replaced: wait for the outcome
            }
            Child existing = cur.children().get(name);
            if (child.equals(existing)) {
                return cur; // linked by an earlier try whose answer was lost
            }
            if (existing != null) {
                if (existing.moving()) {
                    throw new Retry(existing.move(), parent, name);
                }
                throw new FileAlreadyExistsException(FileTree.display(key));
            }
            return cur.with(name, child);
        });
    }

    /** Sets the times of the node at {@code key}; {@code null} keeps a value. */
    void setTimes(String key, Long created, Long modified) throws IOException {
        Found f = find(key);
        if (f == null) {
            throw new NoSuchFileException(FileTree.display(key));
        }
        maps.update(metaMap, f.child().node(), current -> {
            if (current == null) {
                throw new NoSuchFileException(FileTree.display(key));
            }
            FileEntry e = FileEntry.decode(current);
            return e.withTimes(created != null ? created : e.created(), modified != null ? modified : e.modified())
                    .encode();
        });
    }

    // --- deleting -----------------------------------------------------------------------------

    /**
     * Deletes the file or empty directory at {@code key}: closes a directory, unlinks the name, then
     * removes the node and releases a file's content.
     *
     * @return false if nothing was there
     */
    boolean delete(String key) throws IOException {
        String name = nameOf(key);
        return retrying(key, () -> {
            String parent = directoryOrNull(FileTree.parentOf(key));
            DirectoryRecord r = parent == null ? null : record(parent);
            Child c = r == null ? null : r.children().get(name);
            if (c == null) {
                return false;
            }
            if (c.moving()) {
                throw new Retry(c.move(), parent, name);
            }
            String token = ids.get();
            if (c.directory()) {
                close(c.node(), token, key);
            }
            try {
                changeRecord(parent, cur -> {
                    if (cur == null || !c.equals(cur.children().get(name))) {
                        throw new Retry();
                    }
                    return cur.without(name);
                });
            } catch (IOException | RuntimeException failed) {
                if (c.directory()) {
                    reopen(c.node(), token);
                }
                throw failed;
            }
            forget(c);
            return true;
        });
    }

    /** Closes an empty directory: it takes no new child until reopened or removed. */
    private void close(String dir, String token, String key) throws IOException {
        changeRecord(dir, cur -> {
            if (cur == null) {
                throw new Retry(); // removed meanwhile: look again
            }
            if (cur.closed()) {
                if (token.equals(cur.closedBy())) {
                    return cur;
                }
                throw Retry.closed(dir);
            }
            for (Map.Entry<String, Child> e : cur.children().entrySet()) {
                if (e.getValue().moving()) {
                    throw new Retry(e.getValue().move(), dir, e.getKey());
                }
            }
            if (!cur.children().isEmpty()) {
                throw new DirectoryNotEmptyException(FileTree.display(key));
            }
            return cur.closed(token, clock.millis());
        });
    }

    private void reopen(String dir, String token) throws IOException {
        changeRecord(dir, cur -> cur != null && token.equals(cur.closedBy()) ? cur.reopened() : cur);
    }

    /**
     * Clears a closed directory in the way: the move that closed it is settled (aborted if not
     * committed) and the directory reopened; a directory closed by a delete is reopened once the
     * delete is silent for {@code staleAfter}, and left closed while it may still be running.
     */
    private void clearClosed(String dir, Duration staleAfter) throws IOException {
        DirectoryRecord r = record(dir);
        if (r == null || !r.closed()) {
            return;
        }
        if (moveRecord(r.closedBy()) != null) {
            settle(r.closedBy(), null, null);
            reopen(dir, r.closedBy());
        } else if (clock.millis() - r.since() > staleAfter.toMillis()) {
            reopen(dir, r.closedBy());
        }
    }

    /** Removes a node no name points to any more, and releases a file's content. */
    private void forget(Child c) throws IOException {
        if (c.directory()) {
            maps.delete(dirMap, c.node());
            maps.delete(metaMap, c.node());
            return;
        }
        while (true) {
            byte[] raw = maps.get(metaMap, c.node());
            if (raw == null) {
                return;
            }
            if (maps.swap(metaMap, c.node(), raw, null)) {
                releaser.release(FileEntry.decode(raw).contentId(), c.node());
                return;
            }
        }
    }

    // --- moving -------------------------------------------------------------------------------

    /**
     * Moves the file or directory at {@code from} to {@code to}, atomically: readers see it at
     * {@code from} until one instant, at {@code to} after it. Nothing below a moved directory is
     * rewritten, nor any block copied.
     *
     * @param replace replace a file or an empty directory at {@code to}
     */
    void move(String from, String to, boolean replace) throws IOException {
        retrying(from, () -> {
            moveOnce(from, to, replace);
            return null;
        });
    }

    private void moveOnce(String from, String to, boolean replace) throws IOException {
        String toDir = directory(FileTree.parentOf(to));
        String fromDir = directoryOrNull(FileTree.parentOf(from));
        String fromName = nameOf(from);
        DirectoryRecord source = fromDir == null ? null : record(fromDir);
        Child c = source == null ? null : source.children().get(fromName);
        if (c == null) {
            throw new NoSuchFileException(FileTree.display(from));
        }
        if (c.moving()) {
            throw new Retry(c.move(), fromDir, fromName);
        }
        if (fromDir.equals(toDir)) {
            rename(toDir, fromName, nameOf(to), c, replace, to);
        } else {
            relink(fromDir, from, c, toDir, to, replace);
        }
    }

    /** A move inside one directory: one compare-and-set on its record. */
    private void rename(String dir, String fromName, String toName, Child c, boolean replace, String to)
            throws IOException {
        DirectoryRecord r = record(dir);
        Child t = r == null ? null : r.children().get(toName);
        if (t != null && t.moving()) {
            throw new Retry(t.move(), dir, toName);
        }
        if (t != null && !replace) {
            throw new FileAlreadyExistsException(FileTree.display(to));
        }
        String token = ids.get();
        if (t != null && t.directory()) {
            close(t.node(), token, to);
        }
        try {
            changeRecord(dir, cur -> {
                if (cur != null
                        && c.equals(cur.children().get(toName))
                        && !cur.children().containsKey(fromName)) {
                    return cur; // done by an earlier try whose answer was lost
                }
                if (cur == null
                        || !c.equals(cur.children().get(fromName))
                        || !Objects.equals(t, cur.children().get(toName))) {
                    throw new Retry();
                }
                return cur.without(fromName).with(toName, c);
            });
        } catch (IOException | RuntimeException failed) {
            if (t != null && t.directory()) {
                reopen(t.node(), token);
            }
            throw failed;
        }
        if (t != null) {
            forget(t);
        }
    }

    /**
     * A move between two directories: prepares a move record, marks both names, commits the record,
     * then clears the marks. Fails over to an abort that undoes the marks.
     */
    private void relink(String fromDir, String from, Child c, String toDir, String to, boolean replace)
            throws IOException {
        String fromName = nameOf(from);
        String toName = nameOf(to);
        DirectoryRecord target = record(toDir);
        if (target == null) {
            throw new NoSuchFileException(FileTree.display(FileTree.parentOf(to)));
        }
        Child t = target.children().get(toName);
        if (t != null && t.moving()) {
            throw new Retry(t.move(), toDir, toName);
        }
        if (t != null && !replace) {
            throw new FileAlreadyExistsException(FileTree.display(to));
        }
        String id = ids.get();
        MoveRecord prepared = MoveRecord.prepared(clock.millis(), fromDir, fromName, toDir, toName);
        maps.putIfAbsent(moveMap, id, prepared.encode());
        boolean committed = false;
        try {
            // Publish PREPARED before taking the lease. A successor can then always
            // settle this exact move before checking the tree for cycles.
            if (c.directory()) {
                lock.take(id);
                requireOutside(c, toDir, from, to);
            }
            touch(c.node());
            if (t != null && t.directory()) {
                close(t.node(), id, to);
            }
            Child leaving = c.leaving(id);
            changeRecord(fromDir, cur -> {
                Child now = cur == null ? null : cur.children().get(fromName);
                if (leaving.equals(now)) {
                    return cur;
                }
                if (!c.equals(now)) {
                    throw new Retry();
                }
                return cur.with(fromName, leaving);
            });
            Child arriving = c.arriving(id, t);
            changeRecord(toDir, cur -> {
                if (cur == null) {
                    throw new NoSuchFileException(FileTree.display(FileTree.parentOf(to)));
                }
                Child now = cur.children().get(toName);
                if (arriving.equals(now)) {
                    return cur;
                }
                if (cur.closed()) {
                    throw Retry.closed(toDir);
                }
                if (!Objects.equals(t, now)) {
                    throw new Retry();
                }
                return cur.with(toName, arriving);
            });
            committed = swap(
                    moveMap,
                    id,
                    prepared.encode(),
                    prepared.in(MoveRecord.State.COMMITTED, clock.millis()).encode());
            if (!committed) {
                throw new Retry(); // aborted by an operation it was in the way of
            }
        } catch (IOException | RuntimeException failed) {
            if (!committed) {
                settle(id, null, null);
                // marks set after someone else aborted the move and dropped its record
                undoMark(id, toDir, toName);
                undoMark(id, fromDir, fromName);
                if (t != null && t.directory()) {
                    reopen(t.node(), id);
                }
            }
            throw failed;
        } finally {
            if (c.directory()) {
                lock.release(id);
            }
        }
        try {
            complete(id, prepared);
        } catch (IOException | RuntimeException cleanup) {
            // The move is done; its marks resolve through the committed record until someone clears them.
            LOG.log(
                    System.Logger.Level.DEBUG,
                    "Move " + id + " committed, marks left to clear: "
                            + (cleanup == null ? "unknown" : cleanup.getClass().getSimpleName()));
        }
    }

    /** Refuses to move a directory below itself: run under the move lock, so the check stays true. */
    private void requireOutside(Child moved, String toDir, String from, String to) throws IOException {
        String parentKey = FileTree.parentOf(to);
        String dir = ROOT;
        if (!parentKey.isEmpty()) {
            for (String segment : parentKey.split("/", -1)) {
                SortedMap<String, Child> children = visible(dir);
                Child c = children == null ? null : children.get(segment);
                if (c == null || !c.directory()) {
                    throw new Retry(); // renamed meanwhile
                }
                if (c.node().equals(moved.node())) {
                    throw new FileSystemException(
                            FileTree.display(from), FileTree.display(to), "cannot move a directory into itself");
                }
                dir = c.node();
            }
        }
        if (!dir.equals(toDir)) {
            throw new Retry();
        }
    }

    /** Marks a node as moved now, so that the sweep leaves it alone while its names change. */
    private void touch(String node) throws IOException {
        long now = clock.millis();
        maps.update(
                metaMap,
                node,
                current -> current == null
                        ? null
                        : FileEntry.decode(current).touchedAt(now).encode());
    }

    /**
     * Brings a move to its end: completes it if it committed, aborts and undoes it otherwise. With
     * no move record, undoes the mark of {@code moveId} found on {@code name} in {@code dir} (when
     * given): a move that never committed left it.
     */
    private void settle(String moveId, String dir, String name) throws IOException {
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            byte[] raw = maps.get(moveMap, moveId);
            if (raw == null) {
                if (dir != null) {
                    undoMark(moveId, dir, name);
                }
                return;
            }
            MoveRecord m = MoveRecord.decode(raw);
            switch (m.state()) {
                case COMMITTED -> {
                    complete(moveId, m);
                    return;
                }
                case ABORTED -> {
                    rollback(moveId, m);
                    return;
                }
                case PREPARED -> {
                    if (swap(
                            moveMap,
                            moveId,
                            raw,
                            m.in(MoveRecord.State.ABORTED, clock.millis()).encode())) {
                        rollback(moveId, m);
                        return;
                    }
                }
            }
        }
        throw new FileSystemException(null, null, "move " + moveId + " changed too often to be settled");
    }

    /** Clears the marks of a committed move: the target name settles, the source name goes. */
    private void complete(String id, MoveRecord m) throws IOException {
        Child[] replaced = {null};
        changeRecord(m.toDir(), cur -> {
            replaced[0] = null;
            Child c = cur == null ? null : cur.children().get(m.toName());
            if (c == null || !id.equals(c.move()) || !c.incoming()) {
                return cur;
            }
            replaced[0] = c.replaced();
            return cur.with(m.toName(), c.settled());
        });
        changeRecord(m.fromDir(), cur -> {
            Child c = cur == null ? null : cur.children().get(m.fromName());
            return c != null && id.equals(c.move()) && !c.incoming() ? cur.without(m.fromName()) : cur;
        });
        if (replaced[0] != null) {
            forget(replaced[0]);
        }
        maps.delete(moveMap, id);
    }

    /** Undoes the marks of an aborted move, then forgets it. */
    private void rollback(String id, MoveRecord m) throws IOException {
        undoMark(id, m.toDir(), m.toName());
        undoMark(id, m.fromDir(), m.fromName());
        maps.delete(moveMap, id);
    }

    /** Restores what {@code name} in {@code dir} was before the mark of move {@code id}, if it carries it. */
    private void undoMark(String id, String dir, String name) throws IOException {
        Child[] restored = {null};
        changeRecord(dir, cur -> {
            restored[0] = null;
            Child c = cur == null ? null : cur.children().get(name);
            if (c == null || !id.equals(c.move())) {
                return cur;
            }
            if (!c.incoming()) {
                return cur.with(name, c.settled());
            }
            restored[0] = c.replaced();
            return c.replaced() == null ? cur.without(name) : cur.with(name, c.replaced());
        });
        if (restored[0] != null && restored[0].directory()) {
            reopen(restored[0].node(), id);
        }
    }

    // --- repair -------------------------------------------------------------------------------

    /**
     * Repairs what crashes left in the names, and returns how many unreachable nodes it removed:
     * <ul>
     *   <li>moves unchanged for {@code staleAfter}: completed if committed, undone otherwise; a move
     *       lock whose lease ran out;</li>
     *   <li>directories closed for {@code staleAfter} by a delete that never ended: reopened;</li>
     *   <li>nodes that no name points to, untouched for {@code staleAfter}: a node died between
     *       writing a node and linking it, or between unlinking it and removing it.</li>
     * </ul>
     * Scans the moves, directories and meta maps. A node a scan finds unlinked is confirmed by walking
     * the tree from the root, one directory record at a time, under the move lock: a scan may miss
     * entries whose partition is changing hands, a walk does not.
     */
    int repair(Duration staleAfter) throws IOException {
        long stale = staleAfter.toMillis();
        for (KeyValue kv : maps.entries(moveMap)) {
            String id = new String(kv.key(), StandardCharsets.UTF_8);
            if (id.equals(MoveLock.KEY)) {
                lock.dropExpired(kv.value());
            } else if (clock.millis() - MoveRecord.decode(kv.value()).since() > stale) {
                settle(id, null, null);
            }
        }
        Set<String> scanned = new HashSet<>();
        for (KeyValue kv : maps.entries(dirMap)) {
            String dir = new String(kv.key(), StandardCharsets.UTF_8);
            DirectoryRecord r = DirectoryRecord.decode(kv.value());
            addLinked(r, scanned);
            if (r.closed()) {
                clearClosed(dir, staleAfter);
            }
        }
        List<String> candidates = new ArrayList<>();
        for (KeyValue kv : maps.entries(metaMap)) {
            String node = new String(kv.key(), StandardCharsets.UTF_8);
            if (!scanned.contains(node)
                    && clock.millis() - FileEntry.decode(kv.value()).touched() > stale) {
                candidates.add(node);
            }
        }
        if (candidates.isEmpty()) {
            return 0;
        }
        String holder = ids.get();
        lock.take(holder);
        Set<String> linked;
        try {
            linked = walk(holder);
        } finally {
            lock.release(holder);
        }
        if (linked == null) {
            return 0; // the walk outlived the lock's lease: a directory may have moved under it
        }
        int removed = 0;
        for (String node : candidates) {
            byte[] raw = maps.get(metaMap, node);
            if (linked.contains(node) || raw == null) {
                continue;
            }
            FileEntry e = FileEntry.decode(raw);
            if (clock.millis() - e.touched() <= stale) {
                continue;
            }
            DirectoryRecord r = e.directory() ? record(node) : null;
            if (r != null && !r.children().isEmpty()) {
                continue; // cannot happen: only empty directories are unlinked
            }
            forget(Child.of(node, e.directory()));
            removed++;
        }
        return removed;
    }

    /**
     * Every node reachable from the root, through settled names and marks alike; {@code null} if the
     * move lock, renewed on the way, was lost.
     */
    private Set<String> walk(String holder) throws IOException {
        Set<String> linked = new HashSet<>();
        Deque<String> dirs = new ArrayDeque<>(List.of(ROOT));
        linked.add(ROOT);
        long renewed = clock.millis();
        while (!dirs.isEmpty()) {
            if (clock.millis() - renewed > MoveLock.LEASE.toMillis() / 3) {
                if (!lock.renew(holder)) {
                    return null;
                }
                renewed = clock.millis();
            }
            DirectoryRecord r = record(dirs.poll());
            if (r == null) {
                continue;
            }
            for (Child c : r.children().values()) {
                for (Child x : c.replaced() == null ? List.of(c) : List.of(c, c.replaced())) {
                    if (linked.add(x.node()) && x.directory()) {
                        dirs.add(x.node());
                    }
                }
            }
        }
        return linked;
    }

    private static void addLinked(DirectoryRecord r, Set<String> into) {
        for (Child c : r.children().values()) {
            into.add(c.node());
            if (c.replaced() != null) {
                into.add(c.replaced().node());
            }
        }
    }

    // --- changes ------------------------------------------------------------------------------

    /** The next record from the current one ({@code null}: no record); the very same object means "no change". */
    @FunctionalInterface
    private interface RecordChange {
        DirectoryRecord apply(DirectoryRecord current) throws IOException;
    }

    /** Applies {@code change} to {@code dir}'s record with compare-and-set, again on contention. */
    private void changeRecord(String dir, RecordChange change) throws IOException {
        changeRecord(maps, dir, change);
    }

    private void changeRecord(TreeMaps writes, String dir, RecordChange change) throws IOException {
        byte[] raw = maps.get(dirMap, dir);
        while (true) {
            DirectoryRecord current = decodeRecord(dir, raw);
            DirectoryRecord next = change.apply(current);
            if (next == current) {
                return;
            }
            byte[] bytes = next == null ? null : next.encode();
            if (writes.swap(dirMap, dir, raw, bytes)) {
                return;
            }
            byte[] after = maps.get(dirMap, dir);
            if (Arrays.equals(after, bytes)) {
                return; // applied by the try whose answer was lost
            }
            raw = after;
        }
    }

    /** {@link TreeMaps#swap}, counting a swap whose answer was lost but that took effect as done. */
    private boolean swap(String map, String key, byte[] current, byte[] next) throws IOException {
        return maps.swap(map, key, current, next) || Arrays.equals(maps.get(map, key), next);
    }

    @FunctionalInterface
    private interface Attempt<T> {
        T run() throws IOException;
    }

    /** Runs {@code attempt} until it gets through, clearing what stood in its way between tries. */
    private <T> T retrying(String key, Attempt<T> attempt) throws IOException {
        for (int tries = 1; ; tries++) {
            try {
                return attempt.run();
            } catch (Retry r) {
                if (tries >= MAX_ATTEMPTS) {
                    throw new FileSystemException(FileTree.display(key), null, "changed too often to be updated");
                }
                if (r.move != null) {
                    settle(r.move, r.dir, r.name);
                } else if (r.closed != null) {
                    clearClosed(r.closed, FileTree.DEFAULT_STALE_AFTER);
                    pause.pause(Duration.ofMillis(Math.min(tries, 20)));
                } else if (tries > 3) {
                    pause.pause(Duration.ofMillis(Math.min(tries, 20)));
                }
            }
        }
    }

    /** What stood in an operation's way, to clear before it tries again. Never leaves this class. */
    private static final class Retry extends IOException {
        private static final long serialVersionUID = 1L;

        /** A move to settle, and where its mark was found. */
        final transient String move;

        final transient String dir;
        final transient String name;

        /** A closed directory: reopened if its closer is silent, waited for otherwise. */
        final transient String closed;

        /** Something changed meanwhile: just look again. */
        Retry() {
            this(null, null, null, null);
        }

        Retry(String move, String dir, String name) {
            this(move, dir, name, null);
        }

        private Retry(String move, String dir, String name, String closed) {
            super(null, null);
            this.move = move;
            this.dir = dir;
            this.name = name;
            this.closed = closed;
        }

        static Retry closed(String dir) {
            return new Retry(null, null, null, dir);
        }

        @Override
        public synchronized Throwable fillInStackTrace() {
            return this;
        }
    }

    private static String nameOf(String key) {
        return key.substring(key.lastIndexOf('/') + 1);
    }
}
