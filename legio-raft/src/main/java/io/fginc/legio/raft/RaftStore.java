package io.fginc.legio.raft;

import io.fginc.legio.spi.JournalDisk;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Supplier;

/**
 * Where a member keeps its Raft state: its Raft id, how the CP groups were formed ({@link Boot}),
 * and each group's {@link RaftStorage}. On disk under a directory when the member persists, so that
 * a restarted member is the same peer; in memory otherwise, a new peer at each start.
 */
public final class RaftStore implements AutoCloseable {

    /**
     * How this member came to the CP groups: {@code id} names the initial CP members; {@code peers}
     * are those members when this member formed the groups with them, empty when it joined groups
     * already formed.
     */
    record Boot(String id, List<Peer> peers) {}

    private static final String NODE = "node";
    private static final String GROUPS = "groups";

    private final JournalDisk disk;
    private final Path dir;
    private final String raftId;
    private Boot boot;

    private RaftStore(JournalDisk disk, Path dir, String raftId, Boot boot) {
        this.disk = disk;
        this.dir = dir;
        this.raftId = raftId;
        this.boot = boot;
    }

    /** A store that keeps nothing: the member gets the Raft id {@code raftId}, new at each start. */
    public static RaftStore memory(String raftId) {
        return new RaftStore(null, null, raftId, null);
    }

    /**
     * The store in {@code dir} on {@code disk}: the Raft id found there, or a new one from {@code
     * newId} when the directory holds none.
     */
    public static RaftStore open(JournalDisk disk, Path directory, Supplier<String> newId) throws IOException {
        Path dir = directory.toAbsolutePath();
        disk.createDirectories(dir);
        Path file = dir.resolve(NODE);
        if (disk.exists(file)) {
            try (InputStream raw = disk.read(file);
                    DataInputStream in = new DataInputStream(raw)) {
                String id = in.readUTF();
                Boot boot = in.readBoolean() ? new Boot(in.readUTF(), Peer.readAll(in)) : null;
                return new RaftStore(disk, dir, id, boot);
            } catch (IOException damaged) {
                throw new IOException("Unreadable Raft identity in " + file + ": " + damaged.getMessage(), damaged);
            }
        }
        RaftStore store = new RaftStore(disk, dir, newId.get(), null);
        store.writeNode();
        return store;
    }

    /** Whether the Raft state survives a restart of the member. */
    boolean durable() {
        return disk != null;
    }

    String raftId() {
        return raftId;
    }

    synchronized Boot boot() {
        return boot;
    }

    /** Records how this member came to the CP groups; durable on return. */
    synchronized void saveBoot(Boot value) throws IOException {
        boot = value;
        if (disk != null) {
            writeNode();
        }
    }

    /** The storage of group {@code name}. */
    RaftStorage group(String name) {
        if (disk == null) {
            return RaftStorage.memory();
        }
        String encoded = HexFormat.of().formatHex(name.getBytes(StandardCharsets.UTF_8));
        return new DiskRaftStorage(disk, dir.resolve(GROUPS).resolve(encoded));
    }

    private void writeNode() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeUTF(raftId);
            out.writeBoolean(boot != null);
            if (boot != null) {
                out.writeUTF(boot.id());
                Peer.writeAll(out, boot.peers());
            }
        }
        Path temp = dir.resolve(NODE + ".tmp");
        try (JournalDisk.AppendFile file = disk.create(temp)) {
            file.append(java.nio.ByteBuffer.wrap(bytes.toByteArray()));
            file.force();
        }
        disk.move(temp, dir.resolve(NODE));
        disk.syncDirectory(dir);
    }

    @Override
    public void close() {}
}
