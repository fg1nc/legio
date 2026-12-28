package io.fginc.legio.collections;

import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.engine.PeerReplication;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Versioned;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Small fully replicated collections. A map key has a single LWW register. A counter has one
 * single-writer running total per process: a member restarted under the same identity starts a
 * new total and never overwrites the one of its earlier process. An observed-remove set has one
 * register per (element, process): removal invalidates only the exact additions observed locally.
 * No removal marker can be discarded safely while a disconnected member may still return.
 *
 * <p>Each named structure has its own lock and index, so an operation costs what its own
 * structure holds, never what the others hold. Changes are pushed to every member as they happen;
 * every sync interval, a member sends each other member a digest of its contents (a hash per name
 * and per {@value #BUCKETS}th of the keys). Both sides of that exchange then push each other only
 * the parts whose hash differs, so that a lost change comes back whichever of the two asks first.
 */
final class Replicas implements PeerReplication {
    private static final int PIECE_BYTES = 1 << 20;

    private record Slot(String name, ByteBuffer key, String owner) {}

    private record Change(Slot slot, Versioned version) {}

    /** Fewest encoded bytes of a {@link Change}: its four lengths, stamp and flags. */
    private static final int CHANGE_BYTES = 25;

    /** Parts of a structure that are compared, and resent, separately. */
    static final int BUCKETS = 64;

    record Batch(List<Change> changes) implements Codec.Writer {
        static Batch read(DataInput in) throws IOException {
            int n = BoundedInput.count(in, CHANGE_BYTES);
            List<Change> changes = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                Slot slot = new Slot(
                        new String(Fields.readBytes(in), StandardCharsets.UTF_8),
                        ByteBuffer.wrap(Fields.readBytes(in)),
                        in.readUTF());
                changes.add(new Change(slot, Fields.readVersioned(in)));
            }
            return new Batch(changes);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(changes.size());
            for (Change c : changes) {
                Fields.writeBytes(out, c.slot.name.getBytes(StandardCharsets.UTF_8));
                Fields.writeBytes(out, c.slot.key.array());
                out.writeUTF(c.slot.owner);
                Fields.writeVersioned(out, c.version);
            }
        }
    }

    /** The hash of one part of a structure, as its sender holds it. */
    record Part(String name, int bucket, long hash) {
        /** Orders parts by name, then bucket, as digests list them. */
        int compareTo(String otherName, int otherBucket) {
            int byName = name.compareTo(otherName);
            return byName != 0 ? byName : Integer.compare(bucket, otherBucket);
        }
    }

    /** Fewest encoded bytes of a {@link Part}: a length, the bucket and the hash. */
    private static final int PART_BYTES = 4 + 4 + 8;

    /**
     * The non-empty parts its sender holds, by name then bucket, and the identity of that sender.
     * A digest covers the parts from its first to its last one, and from the very first part when
     * {@code first}, up to the very last one when {@code last}: a part of that range it does not list
     * is empty at its sender. Parts out of order only make the receiver push more, or less, this
     * time. The receiver pushes its own contents of the parts of the range it holds
     * otherwise to the sender, and answers with the listed parts among them, with its own hashes; the
     * sender then pushes its contents of those parts in turn.
     */
    record Digest(String sender, boolean first, boolean last, List<Part> parts) implements Codec.Writer {
        static Digest read(DataInput in) throws IOException {
            String sender = in.readUTF();
            boolean first = in.readBoolean();
            boolean last = in.readBoolean();
            int n = BoundedInput.count(in, PART_BYTES);
            List<Part> parts = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                String name = new String(Fields.readBytes(in), StandardCharsets.UTF_8);
                int bucket = in.readInt();
                if (bucket < 0 || bucket >= BUCKETS) throw new IOException("Malformed message: bucket " + bucket);
                parts.add(new Part(name, bucket, in.readLong()));
            }
            return new Digest(sender, first, last, parts);
        }

        /** An answer: the listed parts its sender holds otherwise, covering nothing else. */
        static Digest answer(String sender, List<Part> parts) {
            return new Digest(sender, false, false, parts);
        }

        /** Whether this digest covers part {@code bucket} of {@code name}. */
        boolean covers(String name, int bucket) {
            if (parts.isEmpty()) return first && last;
            if (!first && parts.getFirst().compareTo(name, bucket) > 0) return false;
            return last || parts.getLast().compareTo(name, bucket) >= 0;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(sender);
            out.writeBoolean(first);
            out.writeBoolean(last);
            out.writeInt(parts.size());
            for (Part p : parts) {
                Fields.writeBytes(out, p.name.getBytes(StandardCharsets.UTF_8));
                out.writeInt(p.bucket);
                out.writeLong(p.hash);
            }
        }
    }

    /** The versions of one key, one per owner: a single one ({@code ""}) for a map key. */
    private static final class Cell {
        String[] owners = new String[0];
        Versioned[] versions = new Versioned[0];

        Versioned get(String owner) {
            for (int i = 0; i < owners.length; i++) if (owners[i].equals(owner)) return versions[i];
            return null;
        }

        /** Stores {@code version}; returns the one it replaced, or null. */
        Versioned put(String owner, Versioned version) {
            for (int i = 0; i < owners.length; i++) {
                if (owners[i].equals(owner)) {
                    Versioned old = versions[i];
                    versions[i] = version;
                    return old;
                }
            }
            owners = Arrays.copyOf(owners, owners.length + 1);
            versions = Arrays.copyOf(versions, versions.length + 1);
            owners[owners.length - 1] = owner;
            versions[versions.length - 1] = version;
            return null;
        }

        Versioned live() {
            for (Versioned v : versions) if (!v.removed()) return v;
            return null;
        }
    }

    /** One named map, counter or set, with its own lock and a hash per bucket of its keys. */
    private static final class Structure {
        final String name;
        final Map<ByteBuffer, Cell> keys = new LinkedHashMap<>();
        final long[] hashes = new long[BUCKETS];
        final int[] counts = new int[BUCKETS];

        Structure(String name) {
            this.name = name;
        }

        Versioned get(ByteBuffer key, String owner) {
            Cell cell = keys.get(key);
            return cell == null ? null : cell.get(owner);
        }

        void put(ByteBuffer key, String owner, Versioned version) {
            Cell cell = keys.computeIfAbsent(key, k -> new Cell());
            Versioned old = cell.put(owner, version);
            int bucket = bucket(key);
            if (old == null) counts[bucket]++;
            else hashes[bucket] -= hash(key, owner, old);
            hashes[bucket] += hash(key, owner, version);
        }

        /** Keeps whichever of the held and the received version wins. */
        void merge(ByteBuffer key, String owner, Versioned next) {
            Versioned old = get(key, owner);
            if (old == null || next.supersedes(old) || (next.removed() && !old.supersedes(next))) put(key, owner, next);
        }

        /** The contents of {@code buckets}, in changes. */
        List<Change> contents(BitSet buckets) {
            List<Change> changes = new ArrayList<>();
            keys.forEach((key, cell) -> {
                if (!buckets.get(bucket(key))) return;
                for (int i = 0; i < cell.owners.length; i++)
                    changes.add(new Change(new Slot(name, key, cell.owners[i]), cell.versions[i]));
            });
            return changes;
        }
    }

    private final Map<String, Structure> state = new ConcurrentHashMap<>();
    private final MemberContext member;
    private final Channel channel;
    private final java.util.concurrent.atomic.AtomicBoolean active = new java.util.concurrent.atomic.AtomicBoolean();
    private final String self;
    /** Owner of this process's counter totals and set additions, and writer of its map versions. */
    private final String process;

    private volatile boolean stopped;

    Replicas(MemberContext member, Channel channel) {
        this.member = member;
        this.channel = channel;
        self = member.self().uuid();
        process = self + "/" + member.newId();
    }

    void activate() {
        if (active.compareAndSet(false, true)) channel.repeat(this::sync);
    }

    @Override
    public void receive(byte[] changes) {
        var batch = Codec.decodeExact(changes, Batch::read);
        if (!batch.changes.isEmpty()) activate();
        merge(batch.changes);
    }

    @Override
    public byte[] compare(byte[] summary) {
        var request = Codec.decodeExact(summary, Digest::read);
        return Codec.encode(differences(request));
    }

    @Override
    public void stop() {
        stopped = true;
    }

    private void checkRunning() {
        if (stopped) throw new LegioException("Legio node is stopped");
        if (channel.inMaintenance()) throw new LegioException("Member in maintenance");
    }

    private Structure structure(String name) {
        return state.computeIfAbsent(name, Structure::new);
    }

    private void merge(List<Change> changes) {
        Structure s = null;
        for (Change c : changes) {
            if (s == null || !s.name.equals(c.slot.name)) s = structure(c.slot.name);
            synchronized (s) {
                channel.requireWritable();
                s.merge(c.slot.key, c.slot.owner, c.version);
            }
        }
    }

    /**
     * The parts {@code digest} lists that this member holds otherwise, with its own hashes. Pushes its
     * own contents of those parts, and of the non-empty parts of the digest's range it does not list,
     * to the sender first: the answer, or the sender's push that follows it, may be lost, and the
     * sender may be the one that missed a change.
     */
    private Digest differences(Digest digest) {
        List<Part> differ = new ArrayList<>();
        List<Part> push = new ArrayList<>();
        Map<String, BitSet> listed = new LinkedHashMap<>();
        for (Part p : digest.parts) {
            listed.computeIfAbsent(p.name, n -> new BitSet(BUCKETS)).set(p.bucket);
            Structure s = state.get(p.name);
            long hash = 0;
            if (s != null) {
                synchronized (s) {
                    hash = s.counts[p.bucket] == 0 ? 0 : s.hashes[p.bucket];
                    if (s.counts[p.bucket] != 0 && hash == p.hash) continue;
                }
            }
            differ.add(new Part(p.name, p.bucket, hash));
        }
        push.addAll(differ);
        for (Structure s : state.values()) {
            BitSet seen = listed.getOrDefault(s.name, new BitSet(BUCKETS));
            synchronized (s) {
                for (int b = 0; b < BUCKETS; b++) {
                    if (s.counts[b] != 0 && !seen.get(b) && digest.covers(s.name, b))
                        push.add(new Part(s.name, b, s.hashes[b]));
                }
            }
        }
        if (!push.isEmpty() && !stopped) {
            for (Member m : channel.peers()) {

                if (m.uuid().equals(digest.sender)) repair(m, push);
            }
        }
        return Digest.answer(self, differ);
    }

    /** Pushes to {@code member} this member's contents of {@code parts}. */
    private void repair(Member member, List<Part> parts) {
        if (!channel.peers().contains(member)) return;
        Map<String, BitSet> buckets = new LinkedHashMap<>();
        for (Part p : parts)
            buckets.computeIfAbsent(p.name, n -> new BitSet(BUCKETS)).set(p.bucket);
        List<Change> changes = new ArrayList<>();
        buckets.forEach((name, wanted) -> {
            Structure s = state.get(name);
            if (s == null) return;
            synchronized (s) {
                changes.addAll(s.contents(wanted));
            }
        });
        for (Batch batch : cut(changes, Replicas::bytes, Batch::new)) channel.send(member, Codec.encode(batch));
    }

    /** {@code items} in messages of {@link #PIECE_BYTES} at most past their first item. */
    private static <T, M> List<M> cut(
            List<T> items, java.util.function.ToLongFunction<T> size, Function<List<T>, M> message) {
        List<M> messages = new ArrayList<>();
        List<T> current = new ArrayList<>();
        long bytes = 0;
        for (T item : items) {
            long n = size.applyAsLong(item);
            if (!current.isEmpty() && bytes + n > PIECE_BYTES) {
                messages.add(message.apply(current));
                current = new ArrayList<>();
                bytes = 0;
            }
            current.add(item);
            bytes += n;
        }
        if (!current.isEmpty()) messages.add(message.apply(current));
        return messages;
    }

    /** The whole state, in batches of {@link #PIECE_BYTES} at most past their first change. */
    List<Batch> snapshot() {
        BitSet all = new BitSet(BUCKETS);
        all.set(0, BUCKETS);
        List<Change> changes = new ArrayList<>();
        for (Structure s : state.values()) {
            synchronized (s) {
                changes.addAll(s.contents(all));
            }
        }
        return cut(changes, Replicas::bytes, Batch::new);
    }

    /**
     * The hash of every non-empty part, by name then bucket, in digests of {@link
     * #PIECE_BYTES} at most that cover every part between them; none when this member holds
     * nothing.
     */
    List<Digest> digests() {
        List<Part> parts = new ArrayList<>();
        List<Structure> structures = new ArrayList<>(state.values());
        structures.sort(java.util.Comparator.comparing(s -> s.name));
        for (Structure s : structures) {
            synchronized (s) {
                for (int b = 0; b < BUCKETS; b++) {
                    if (s.counts[b] != 0) parts.add(new Part(s.name, b, s.hashes[b]));
                }
            }
        }
        List<List<Part>> pieces = cut(parts, p -> PART_BYTES + 3L * p.name.length(), list -> list);
        List<Digest> digests = new ArrayList<>(pieces.size());
        for (int i = 0; i < pieces.size(); i++)
            digests.add(new Digest(self, i == 0, i == pieces.size() - 1, pieces.get(i)));
        return digests;
    }

    /** About the encoded bytes of {@code change}. */
    private static long bytes(Change change) {
        Versioned v = change.version;
        return 2L * CHANGE_BYTES
                + 3L * change.slot.name.length()
                + change.slot.key.remaining()
                + 3L * change.slot.owner.length()
                + (v.value() == null ? 0 : v.value().length)
                + (v.writer() == null ? 0 : 3L * v.writer().length());
    }

    /**
     * Repairs missed changes and bootstraps new members. Each other member gets a digest, pushes back
     * its contents of the parts it holds otherwise and answers with those this member listed; this
     * member's contents of those parts are then pushed to it. A cluster in agreement exchanges only
     * digests. Never waits under a structure's lock.
     */
    private void sync() {
        if (stopped || channel.inMaintenance()) return;
        var peers = channel.peers();
        for (Digest part : digests()) {
            byte[] digest = Codec.encode(part);
            for (Member peer : peers) {
                channel.request(peer, digest).thenAccept(answer -> {
                    var differ = Codec.decodeExact(answer, Digest::read);
                    if (!differ.parts.isEmpty() && !stopped) repair(peer, differ.parts);
                });
            }
        }
    }

    @Override
    public void leaving() {
        if (state.isEmpty()) return;
        var peers = channel.peers();
        for (Batch part : snapshot()) {
            byte[] batch = Codec.encode(part);
            for (Member peer : peers) {
                try {
                    channel.confirm(peer, batch);
                } catch (IOException ignored) {
                    // Graceful shutdown is best effort. Maintenance requires confirmation below.
                }
            }
        }
    }

    @Override
    public void confirmCopies() throws IOException {
        if (state.isEmpty()) return;
        var peers = channel.peers().stream().filter(peer -> !peer.lite()).toList();
        for (Batch part : snapshot()) {
            byte[] batch = Codec.encode(part);
            for (Member peer : peers) channel.confirm(peer, batch);
        }
    }

    private void publish(List<Change> changes) {
        if (changes.isEmpty()) return;
        byte[] batch = Codec.encode(new Batch(changes));
        for (Member peer : channel.peers()) channel.send(peer, batch);
    }

    public byte[] get(String name, byte[] key) {
        checkRunning();
        Structure s = state.get(name);
        if (s == null) return null;
        synchronized (s) {
            Versioned v = s.get(ByteBuffer.wrap(key), "");
            return v == null ? null : v.value();
        }
    }

    public byte[] put(String name, byte[] key, byte[] value) {
        ByteBuffer k = ByteBuffer.wrap(key);
        Structure s = structure(name);
        Versioned previous;
        Change change;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            previous = s.get(k, "");
            change = write(s, k, previous, value);
        }
        publish(List.of(change));
        return previous == null ? null : previous.value();
    }

    /**
     * Writes {@code value} ({@code null}: removes) only if this member's copy holds exactly
     * {@code expected} ({@code null}: absent), in one step on this member; returns whether it wrote.
     * Like every write, it then competes with the other members' writes by timestamp.
     */
    public boolean putIf(String name, byte[] key, byte[] expected, byte[] value) {
        ByteBuffer k = ByteBuffer.wrap(key);
        Structure s = structure(name);
        Change change;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            Versioned previous = s.get(k, "");
            if (!Arrays.equals(previous == null ? null : previous.value(), expected)) return false;
            change = write(s, k, previous, value);
        }
        publish(List.of(change));
        return true;
    }

    /** Refuses an entry larger than one message carries ({@link Channel#maxItemBytes()}). */
    private Change write(Structure s, ByteBuffer key, Versioned previous, byte[] value) {
        long bytes = (long) key.remaining() + (value == null ? 0 : value.length);
        if (bytes > channel.maxItemBytes()) {
            throw new IllegalArgumentException("An entry of " + bytes + " bytes (key and value) is larger than one"
                    + " message between members carries, " + channel.maxItemBytes()
                    + " bytes (maxMessageBytes, LEGIO_MAX_MESSAGE_BYTES)");
        }
        long time = member.timestamp();
        if (previous != null) time = Math.max(time, previous.timestamp() + 1);
        Versioned version = new Versioned(value, time, process);
        s.put(key, "", version);
        return new Change(new Slot(s.name, key, ""), version);
    }

    /** The live keys of {@code name} and their values, in a copy. */
    public Map<ByteBuffer, byte[]> entries(String name) {
        checkRunning();
        Map<ByteBuffer, byte[]> entries = new LinkedHashMap<>();
        Structure s = state.get(name);
        if (s == null) return entries;
        synchronized (s) {
            s.keys.forEach((key, cell) -> {
                Versioned live = cell.live();
                if (live != null) entries.put(key, live.value());
            });
        }
        return entries;
    }

    /** How many live keys {@code name} has, without copying them. */
    public int size(String name) {
        checkRunning();
        Structure s = state.get(name);
        if (s == null) return 0;
        int n = 0;
        synchronized (s) {
            for (Cell cell : s.keys.values()) if (cell.live() != null) n++;
        }
        return n;
    }

    /** Whether {@code key} is live in {@code name}, whoever wrote it. */
    public boolean contains(String name, byte[] key) {
        checkRunning();
        Structure s = state.get(name);
        if (s == null) return false;
        synchronized (s) {
            Cell cell = s.keys.get(ByteBuffer.wrap(key));
            return cell != null && cell.live() != null;
        }
    }

    private static final ByteBuffer TOTAL = ByteBuffer.allocate(0);

    public long total(String name) {
        checkRunning();
        Structure s = state.get(name);
        if (s == null) return 0;
        synchronized (s) {
            return sum(s);
        }
    }

    private static long sum(Structure s) {
        Cell cell = s.keys.get(TOTAL);
        long sum = 0;
        if (cell != null) {
            for (Versioned v : cell.versions) {
                if (v.value() != null && v.value().length == Long.BYTES)
                    sum += ByteBuffer.wrap(v.value()).getLong();
            }
        }
        return sum;
    }

    public long add(String name, long delta) {
        Structure s = structure(name);
        Change change;
        long result;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            Versioned old = s.get(TOTAL, process);
            long value = old == null ? 0 : ByteBuffer.wrap(old.value()).getLong();
            long time = member.timestamp();
            if (old != null) time = Math.max(time, old.timestamp() + 1);
            Versioned version = new Versioned(
                    ByteBuffer.allocate(Long.BYTES).putLong(value + delta).array(), time, process);
            s.put(TOTAL, process, version);
            change = new Change(new Slot(name, TOTAL, process), version);
            result = sum(s);
        }
        publish(List.of(change));
        return result;
    }

    public boolean updateSet(String name, byte[] key, boolean add) {
        ByteBuffer element = ByteBuffer.wrap(key);
        Structure s = structure(name);
        List<Change> changes = new ArrayList<>();
        boolean present = false;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            Cell cell = s.keys.get(element);
            if (cell != null) {
                for (int i = 0; i < cell.owners.length; i++) {
                    if (cell.versions[i].removed()) continue;
                    present = true;
                    if (!add)
                        changes.add(new Change(new Slot(name, element, cell.owners[i]), cell.versions[i].asRemoved()));
                }
            }
            // Even a redundant add must survive a concurrent remove on another member.
            if (add) {
                Versioned old = s.get(element, process);
                long time = member.timestamp();
                if (old != null) time = Math.max(time, old.timestamp() + 1);
                changes.add(new Change(new Slot(name, element, process), new Versioned(new byte[0], time, process)));
            }
            for (Change c : changes) s.put(element, c.slot.owner, c.version);
        }
        publish(changes);
        return add != present;
    }

    /** Bucket of a key: where its hash puts it among the {@value #BUCKETS} parts of its structure. */
    private static int bucket(ByteBuffer key) {
        return (int) (mix(bytesHash(key, 0x9E3779B97F4A7C15L)) >>> 58);
    }

    private static long bytesHash(ByteBuffer key, long seed) {
        long h = seed;
        for (int i = key.position(); i < key.limit(); i++) h = (h ^ (key.get(i) & 0xFF)) * 0x100000001B3L;
        return h;
    }

    /** A 64-bit hash of one version of one slot; a part's hash is the sum of its slots' hashes. */
    private static long hash(ByteBuffer key, String owner, Versioned v) {
        long h = mix(bytesHash(key, 0xCBF29CE484222325L));
        h = mix(h ^ owner.hashCode());
        h = mix(h ^ v.timestamp());
        h = mix(h ^ (v.writer() == null ? 0 : v.writer().hashCode()));
        return mix(h ^ (v.value() == null ? -1 : Arrays.hashCode(v.value())));
    }

    /** The finalizer of MurmurHash3: spreads every input bit over the result. */
    private static long mix(long h) {
        h ^= h >>> 33;
        h *= 0xFF51AFD7ED558CCDL;
        h ^= h >>> 33;
        h *= 0xC4CEB9FE1A85EC53L;
        return h ^ (h >>> 33);
    }
}
