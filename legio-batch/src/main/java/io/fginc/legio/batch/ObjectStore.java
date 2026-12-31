package io.fginc.legio.batch;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.function.BiConsumer;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/// The objects a durable batch freezes, in the application's persistent map. A copied map has its own map
/// under the same prefix, readable by key.
final class ObjectStore {
    private static final int PAGE = 1024 * 1024;
    private static final int TRIES = 20;
    /// Tries of a question asked to every member.
    private static final int ABSENCES = 50;
    private static final String SNAPSHOT = "snapshot/";
    /// Dates each copy of a map until a snapshot names it.
    private static final String COPY = "copy/";
    private static final String ROWS = "/rows/";
    /// Registration of each parent. The hyphen sets these keys apart from those of [Blobs].
    private static final String KEPT = "kept-by/";
    /// Number of attempts, by computation.
    private static final String ATTEMPTS = "attempts-of/";
    /// Accepts any number of entries, except none.
    private static final long SOME = -1;
    /// Characters of the name of a registration.
    private static final int REGISTRATION = 8;

    private final LegioNode node;
    private final MemberContext local;
    private final EngineHost host;
    private final String name;
    private final LegioMap<String, byte[]> objects;
    private final Blobs blobs;

    ObjectStore(LegioNode node, String name) {
        this.node = node;
        this.name = name;
        local = MemberContext.of(node);
        var engine = local.engine(BatchProvider.class);
        if (engine == null) throw new IllegalStateException("Enable Batch.COORDINATION on this member");
        host = engine.host();
        objects = node.<String, byte[]>memberMap(name).withConsistency(Consistency.QUORUM);
        blobs = new Blobs(local, objects);
    }

    /// One name per family of maps this store writes to, to check their settings.
    static List<String> maps(String name) {
        return List.of(name, name + "/rows/check", name + "/pages/check");
    }

    /// The same, for a parent.
    static List<String> mapsOfParent(String name) {
        return List.of(name, name + "/rows/check", name + "/pages/check", outputs(name) + "check");
    }

    static String pages(String name, String job) {
        return name + "/pages/" + job;
    }

    /// Prefix of the maps receiving the rows of the batches of a parent.
    static String outputs(String name) {
        return name + "/outputs/";
    }

    /// Returns once two copies hold every byte.
    String put(String kind, byte[] bytes) {
        return blobs.put(kind, bytes);
    }

    /// Reads and checks an object.
    /// @throws MissingArtifactException if it is absent, incomplete or altered
    byte[] get(String kind, String digest) {
        return blobs.get(kind, digest);
    }

    /// Protects an object from the next cleaning.
    /// @throws MissingArtifactException if it is absent
    void touch(String kind, String digest) {
        blobs.touch(kind, digest);
    }

    // --- snapshots

    static String key(String snapshot) {
        return SNAPSHOT + snapshot;
    }

    Snapshot.Header header(String snapshot) {
        byte[] bytes = objects.get(key(snapshot));
        return bytes == null ? null : Snapshot.Header.decode(bytes);
    }

    private LegioMap<byte[], byte[]> rows(String map) {
        return node.<byte[], byte[]>memberMap(map).withConsistency(Consistency.QUORUM);
    }

    Snapshot freeze(String snapshot, String source) throws InterruptedException {
        var copy = copy(snapshot, source, source, SOME, bytes -> bytes);
        if (copy.known() == null) return copy.offered();
        if (!copy.known().equals(copy.offered())) {
            throw new IllegalStateException("Snapshot '" + snapshot + "' already names other data");
        }
        // Written again: reading it does not prove that two copies hold it.
        touch(copy.known());
        return copy.known();
    }

    /// Names a copy of `source`, unless the name already designates one: the first to publish wins and the
    /// others get its snapshot. A function reads the copy under the name of the snapshot.
    ///
    /// @param entries number of entries the source must have, possibly none
    /// @param values gives the value to keep for each stored value, or null to leave the entry out
    /// @throws IllegalStateException if the source has another number of entries or changes meanwhile
    Snapshot publish(String snapshot, String source, long entries, UnaryOperator<byte[]> values)
            throws InterruptedException {
        var header = header(snapshot);
        var known = header == null ? null : header.snapshot();
        if (known == null) {
            var copy = copy(snapshot, source, snapshot, entries, values);
            if (copy.known() == null) return copy.offered();
            known = copy.known();
        }
        touch(known);
        return known;
    }

    /// @param offered what this call copied
    /// @param known what the name already designated, or null when this call named its copy
    private record Copy(Snapshot offered, Snapshot known) {}

    /// @param map name under which functions read the copy
    /// @param entries expected number of entries, or [#SOME]
    /// @param values as in [#publish]
    private Copy copy(String snapshot, String source, String map, long entries, UnaryOperator<byte[]> values)
            throws InterruptedException {
        if (host.config().encrypted().test(source)) {
            throw new IllegalArgumentException("Map '" + source + "' is encrypted: members cannot compute on it");
        }
        String run = local.newId();
        String target = name + ROWS + run;
        var rows = rows(target);
        byte[] started = stamp(local.clock().millis());
        objects.set(COPY + run, started);
        Snapshot.Header header;
        try {
            var before = versions(source);
            var page = new HashMap<byte[], byte[]>();
            long[] size = {0};
            BiConsumer<byte[], byte[]> write = (key, value) -> {
                page.put(key, value);
                size[0] += key.length + value.length;
                if (size[0] >= PAGE) {
                    rows.putAll(page);
                    page.clear();
                    size[0] = 0;
                }
            };
            var copied = scan(source, write, key -> key, values);
            if (!page.isEmpty()) rows.putAll(page);
            if (copied.read() == 0 && entries != 0) {
                throw new IllegalArgumentException("Map '" + source + "' is empty or unknown");
            }
            if (entries != SOME && copied.read() != entries) {
                throw new IllegalStateException(
                        "Map '" + source + "' holds " + copied.read() + " entries instead of " + entries);
            }
            // Every version still there after the copy, and nothing else: the copy is what the map held.
            var after = versions(source);
            var stored = scanCopy(target, (key, value) -> {});
            if (!before.value().equals(after.value())
                    || copied.read() != after.count()
                    || !copied.value().equals(stored.value())) {
                throw new IllegalStateException(
                        "Map '" + source + "' changed while being frozen: stop its writers and try again");
            }
            header = new Snapshot.Header(
                    new Snapshot(snapshot, map, copied.count(), copied.value()),
                    target,
                    local.clock().millis());
            if (!objects.replace(COPY + run, started, stamp(header.used()))) {
                throw new IllegalStateException("The copy of '" + source + "' took so long that it was cleaned");
            }
        } catch (RuntimeException | InterruptedException failure) {
            try {
                discard(run);
            } catch (RuntimeException unavailable) {
                failure.addSuppressed(unavailable);
            }
            throw failure;
        }
        byte[] known = objects.putIfAbsent(key(snapshot), header.encode());
        if (known == null) {
            objects.delete(COPY + run);
            return new Copy(header.snapshot(), null);
        }
        discard(run);
        return new Copy(header.snapshot(), Snapshot.Header.decode(known).snapshot());
    }

    /// Protects a snapshot from the next cleaning.
    /// @throws MissingArtifactException if it is absent or altered
    void touch(Snapshot snapshot) {
        while (true) {
            byte[] known = objects.get(key(snapshot.name()));
            var header = known == null ? null : Snapshot.Header.decode(known);
            if (header == null || !header.snapshot().equals(snapshot)) throw missing(snapshot);
            // Never the same bytes, so that a deletion that read the header leaves the copy.
            long used = Math.max(local.clock().millis(), header.used() + 1);
            var next = new Snapshot.Header(snapshot, header.rows(), used);
            if (objects.replace(key(snapshot.name()), known, next.encode())) return;
        }
    }

    private MissingArtifactException missing(Snapshot snapshot) {
        return new MissingArtifactException("snapshot " + snapshot.name(), "is missing from map '" + name + "'");
    }

    private static byte[] stamp(long millis) {
        return ByteBuffer.allocate(8).putLong(millis).array();
    }

    /// Deletes a copy that no header names.
    private void discard(String run) {
        rows(name + ROWS + run).clear();
        objects.delete(COPY + run);
    }

    // --- objects kept by a parent

    /// @param name differs each time the parent registers again
    /// @param turn even while the parent goes on, odd while someone asks to forget it, [#OVER] once it is decided
    /// @param keys objects it keeps
    record Registration(String name, long turn, TreeSet<String> keys) {
        static final long OVER = -1;

        private Registration at(long next) {
            return new Registration(name, next, keys);
        }

        private byte[] encode() {
            return Codec.encode(out -> {
                out.writeUTF(name);
                out.writeLong(turn);
                out.writeInt(keys.size());
                for (String key : keys) out.writeUTF(key);
            });
        }

        private static Registration decode(byte[] bytes) {
            return Codec.decodeExact(bytes, in -> {
                String name = in.readUTF();
                long turn = in.readLong();
                var keys = new TreeSet<String>();
                for (int i = BoundedInput.count(in, 2); i > 0; i--) keys.add(in.readUTF());
                return new Registration(name, turn, keys);
            });
        }
    }

    /// {@return the registration of a parent, or null}
    Registration registration(String parent) {
        byte[] known = objects.get(KEPT + parent);
        return known == null ? null : Registration.decode(known);
    }

    /// Adds `keys` to what a parent keeps. Call [#touch] on each object afterwards: a cleaning that did not
    /// see this record either leaves an object touched since, or has already deleted it and the call says so.
    ///
    /// @param open whether to register the parent when it is not
    /// @throws IllegalStateException if the parent is not registered and `open` is false, or is being forgotten
    void keep(String parent, Set<String> keys, boolean open) {
        while (true) {
            byte[] known = objects.get(KEPT + parent);
            if (known == null && !open) {
                throw new IllegalStateException("'" + parent + "' keeps nothing: it was released, or never kept");
            }
            var former = known == null
                    ? new Registration(
                            Blobs.digest(local.newId().getBytes(StandardCharsets.UTF_8))
                                    .substring(0, REGISTRATION),
                            0,
                            new TreeSet<>())
                    : Registration.decode(known);
            if (former.turn() == Registration.OVER) {
                throw new IllegalStateException("'" + parent + "' is being forgotten");
            }
            former.keys().addAll(keys);
            if (known == null
                    ? objects.putIfAbsent(KEPT + parent, former.encode()) == null
                    : objects.replace(KEPT + parent, known, former.encode())) return;
        }
    }

    /// Asks to forget a parent, unless someone already does.
    /// @return its registration, or null if it has none
    Registration ending(String parent) {
        while (true) {
            byte[] known = objects.get(KEPT + parent);
            if (known == null) return null;
            var former = Registration.decode(known);
            if ((former.turn() & 1) != 0) return former;
            var next = former.at(former.turn() + 1);
            if (objects.replace(KEPT + parent, known, next.encode())) return next;
        }
    }

    /// Decides what [#ending] asked: to forget the parent, or to go on.
    /// @return the registration, or null if someone decided to go on, or forgot it
    Registration decide(String parent, Registration asked, boolean forget) {
        while (true) {
            byte[] known = objects.get(KEPT + parent);
            if (known == null) return null;
            var former = Registration.decode(known);
            if (!former.name().equals(asked.name())) return null;
            if (former.turn() == Registration.OVER) return former;
            if (former.turn() != asked.turn()) return null;
            var next = former.at(forget ? Registration.OVER : former.turn() + 1);
            if (objects.replace(KEPT + parent, known, next.encode())) return next;
        }
    }

    /// Removes a registration that is over. Another one, made since, stays.
    void forget(String parent, String registration) {
        byte[] known = objects.get(KEPT + parent);
        if (known == null) return;
        var last = Registration.decode(known);
        // Nothing is added to it any more: only the same call, from another member, can come first.
        if (last.turn() == Registration.OVER && last.name().equals(registration)) {
            objects.remove(KEPT + parent, known);
        }
    }

    /// Leaves what a parent kept to the next cleaning.
    void release(String parent) {
        objects.delete(KEPT + parent);
    }

    List<String> parents() {
        return objects.keySet().stream()
                .filter(key -> key.startsWith(KEPT))
                .map(key -> key.substring(KEPT.length()))
                .sorted()
                .toList();
    }

    /// Keys of the objects the registered parents keep. Fails rather than forget one.
    /// @param except name of a registration to leave out, or null
    Set<String> kept(String except) {
        var kept = new TreeSet<String>();
        for (String parent : parents()) {
            var registration = registration(parent);
            if (registration != null && !registration.name().equals(except)) kept.addAll(registration.keys());
        }
        return kept;
    }

    // --- cleaning

    /// Deletes what nobody asked to keep since `limit` and no batch or parent uses. An object takes its place among
    /// those used before a batch names it. Reading the dates first, the batches second, then deleting only
    /// what did not change is therefore enough, without stopping anyone.
    ///
    /// @param used keys the batches and the parents need, asked for once the dates are read
    /// @return objects deleted
    List<String> clean(long limit, Supplier<Set<String>> used) {
        var unused = blobs.unused(limit);
        var copies = new TreeMap<String, byte[]>();
        for (String key : List.copyOf(objects.keySet())) {
            byte[] value = key.startsWith(SNAPSHOT) || key.startsWith(COPY) ? objects.get(key) : null;
            if (value == null) continue;
            if (key.startsWith(COPY)) {
                if (ByteBuffer.wrap(value).getLong() < limit) copies.put(key, value);
            } else if (Snapshot.Header.decode(value).used() < limit) unused.put(key, value);
        }
        var deleted = delete(unused, used.get());
        if (!copies.isEmpty()) abandoned(copies);
        blobs.sweep(limit);
        return deleted;
    }

    /// Deletes these objects, whenever they were used, except those somebody uses or asks for meanwhile.
    ///
    /// @param used as in [#clean]
    void delete(Set<String> keys, Supplier<Set<String>> used) {
        var headers = new TreeMap<String, byte[]>();
        for (String key : keys) {
            byte[] header = objects.get(key);
            if (header != null) headers.put(key, header);
        }
        if (!headers.isEmpty()) delete(headers, used.get());
    }

    /// @param headers header of each object, read before `kept` was known
    private List<String> delete(Map<String, byte[]> headers, Set<String> kept) {
        var deleted = new ArrayList<String>();
        headers.forEach((key, header) -> {
            if (kept.contains(key)) return;
            if (!key.startsWith(SNAPSHOT)) {
                if (blobs.delete(key, header)) deleted.add(key.replace('/', ' '));
                return;
            }
            String run = Snapshot.Header.decode(header).rows().substring((name + ROWS).length());
            // An interruption between these steps leaves the copy to the next cleaning.
            objects.set(COPY + run, stamp(0));
            if (objects.remove(key, header)) {
                discard(run);
                deleted.add("snapshot " + key.substring(SNAPSHOT.length()));
            } else objects.delete(COPY + run);
        });
        return List.copyOf(deleted);
    }

    /// Copies whose author stopped before naming them, or after.
    private void abandoned(Map<String, byte[]> copies) {
        var named = new HashSet<String>();
        for (String key : List.copyOf(objects.keySet())) {
            byte[] header = key.startsWith(SNAPSHOT) ? objects.get(key) : null;
            if (header != null) named.add(Snapshot.Header.decode(header).rows());
        }
        copies.forEach((key, stamp) -> {
            String run = key.substring(COPY.length());
            if (named.contains(name + ROWS + run)) objects.remove(key, stamp);
            else if (objects.replace(key, stamp, stamp(0))) discard(run);
        });
    }

    /// Reads a whole copy again and gives each entry to `visitor`, possibly twice.
    /// @throws MissingArtifactException if the copy is absent, incomplete or altered
    void check(Snapshot expected, BiConsumer<byte[], byte[]> visitor) throws InterruptedException {
        String artifact = "snapshot " + expected.name();
        var header = header(expected.name());
        if (header == null) throw new MissingArtifactException(artifact, "is missing from map '" + name + "'");
        if (!header.snapshot().equals(expected)) throw new MissingArtifactException(artifact, "was altered");
        for (int attempt = 0; ; attempt++) {
            var found = scanCopy(header.rows(), visitor);
            if (found.count() == expected.entries() && found.value().equals(expected.digest())) return;
            // A copy being moved can look incomplete for a moment.
            if (attempt == 2) {
                throw new MissingArtifactException(
                        artifact, "was altered: " + found.count() + " of " + expected.entries() + " entries");
            }
            Thread.sleep(500);
        }
    }

    LegioMap<byte[], byte[]> copy(Snapshot snapshot) {
        var header = header(snapshot.name());
        if (header == null || !header.snapshot().equals(snapshot)) throw missing(snapshot);
        return node.memberMap(header.rows());
    }

    /// {@return the map holding this copy, which has all its entries}
    String whole(Snapshot snapshot) {
        var rows = copy(snapshot);
        long found = rows.size();
        if (found != snapshot.entries()) {
            throw new MissingArtifactException(
                    "snapshot " + snapshot.name(), "has " + found + " of its " + snapshot.entries() + " entries");
        }
        return rows.name();
    }

    // --- computations that are not batches

    long attempts(String id) {
        byte[] known = objects.get(ATTEMPTS + id);
        return known == null ? 0 : ByteBuffer.wrap(known).getLong();
    }

    /// Counts one more attempt. A lost answer leaves a number nobody uses.
    long attempt(String id) {
        while (true) {
            byte[] known = objects.get(ATTEMPTS + id);
            long next = known == null ? 1 : ByteBuffer.wrap(known).getLong() + 1;
            byte[] bytes = ByteBuffer.allocate(8).putLong(next).array();
            boolean counted = known == null
                    ? objects.putIfAbsent(ATTEMPTS + id, bytes) == null
                    : objects.replace(ATTEMPTS + id, known, bytes);
            if (counted) return next;
        }
    }

    /// Writes the entries of a copy in a map, as an application would have.
    ///
    /// @param keys gives the stored form of each key
    void expose(Snapshot snapshot, String map, UnaryOperator<byte[]> keys) throws InterruptedException {
        var target = local.storedMap(map).withConsistency(Consistency.QUORUM);
        var page = new HashMap<byte[], byte[]>();
        long[] size = {0};
        check(snapshot, (key, value) -> {
            page.put(keys.apply(key), value);
            size[0] += key.length + value.length;
            if (size[0] < PAGE) return;
            target.putAll(page);
            page.clear();
            size[0] = 0;
        });
        if (!page.isEmpty()) target.putAll(page);
    }

    void clear(String map) {
        local.storedMap(map).clear();
    }

    /// Erases a computation: the rows of its attempts, its output, then its number of attempts.
    void erase(String id, LongFunction<String> rows, String output) {
        for (long number = attempts(id); number > 0; number--) erase(rows.apply(number));
        erase(output);
        objects.delete(ATTEMPTS + id);
    }

    void erase(String map) {
        local.storedMap(map).withConsistency(Consistency.QUORUM).clear();
    }

    /// Key, date and author of every write a map holds now. Writing a value again, even the same one,
    /// changes the result.
    RowDigest versions(String map) throws InterruptedException {
        var compute = local.engine(Compute.class);
        var context = new Compute.Context(local.newId(), "BATCH", -1, 0);
        byte[] read = MemberContext.encodeTask(new Versions(map));
        for (int attempt = 0; ; attempt++) {
            var total = new RowDigest();
            var seen = new BitSet();
            for (var member : node.members()) {
                if (member.lite()) continue;
                try {
                    Codec.decodeExact(compute.await(compute.submit(member, read, context)), in -> {
                        for (int i = BoundedInput.count(in, 4); i > 0; i--) {
                            int partition = in.readInt();
                            var part = RowDigest.read(in);
                            if (!seen.get(partition)) total.add(part);
                            seen.set(partition);
                        }
                        return null;
                    });
                } catch (ExecutionException failure) {
                    // A member that just joined does not compute yet, and one that leaves no longer does.
                    if (attempt < ABSENCES) break;
                    throw new LegioException("Cannot read the versions of map '" + map + "' on " + member, failure);
                }
            }
            if (seen.cardinality() == host.partitions().partitionCount()) return total;
            if (attempt >= ABSENCES) throw new LegioException("Partitions keep moving: try again");
            Thread.sleep(100);
        }
    }

    /// The versions of the partitions a member is the primary of.
    private record Versions(String map) implements MemberContext.BinaryTask {
        @Override
        public byte[] call(LegioNode member) {
            var host = MemberContext.of(member).engine(BatchProvider.class).host();
            var parts = new TreeMap<Integer, RowDigest>();
            for (int partition = 0; partition < host.partitions().partitionCount(); partition++) {
                var part = new RowDigest();
                boolean primary = host.data().versions(map, partition, version -> {
                    if (!version.removed()) {
                        part.add(version.key(), Codec.encode(out -> {
                            out.writeLong(version.timestamp());
                            out.writeUTF(version.writer());
                        }));
                    }
                });
                if (primary) parts.put(partition, part);
            }
            return Codec.encode(out -> {
                out.writeInt(parts.size());
                for (var part : parts.entrySet()) {
                    out.writeInt(part.getKey());
                    part.getValue().write(out);
                }
            });
        }
    }

    private RowDigest scanCopy(String map, BiConsumer<byte[], byte[]> visitor) throws InterruptedException {
        var format = local.serializer();
        UnaryOperator<byte[]> open = bytes -> (byte[]) format.fromBytes(bytes);
        return scan(map, visitor, open, open);
    }

    /// Reads the stored bytes, without the classes of the entries.
    ///
    /// @param values gives the value to visit, or null to skip the entry
    private RowDigest scan(
            String map, BiConsumer<byte[], byte[]> visitor, UnaryOperator<byte[]> keys, UnaryOperator<byte[]> values)
            throws InterruptedException {
        var total = new RowDigest();
        for (int partition = 0; partition < host.partitions().partitionCount(); partition++) {
            for (int attempt = 0; ; attempt++) {
                Batch.checkInterrupted();
                var part = new RowDigest();
                boolean whole = host.data().scan(map, partition, page -> {
                    for (KeyValue entry : page) {
                        byte[] value = values.apply(entry.value());
                        if (value == null) {
                            part.skipped++;
                            continue;
                        }
                        byte[] key = keys.apply(MemberContext.unframe(entry.key()));
                        part.add(key, value);
                        visitor.accept(key, value);
                    }
                });
                if (whole) {
                    total.add(part);
                    break;
                }
                if (attempt == TRIES) {
                    throw new LegioException("Partition " + partition + " keeps moving: try again");
                }
                Thread.sleep(100);
            }
        }
        return total;
    }

    /// Digest of a set of entries, whatever the order they are read in: the sum of their SHA-256.
    /// It detects losses and damage, not a forger who chooses the entries.
    static final class RowDigest {
        private static final BigInteger LIMIT = BigInteger.ONE.shiftLeft(256);
        private BigInteger sum = BigInteger.ZERO;
        private long count;
        /// Entries read and left out. Not part of the digest.
        private long skipped;

        void add(byte[] key, byte[] value) {
            var sha = Blobs.sha256();
            sha.update(ByteBuffer.allocate(4).putInt(key.length).array());
            sha.update(key);
            sha.update(value);
            sum = sum.add(new BigInteger(1, sha.digest())).mod(LIMIT);
            count++;
        }

        void add(RowDigest part) {
            sum = sum.add(part.sum).mod(LIMIT);
            count += part.count;
            skipped += part.skipped;
        }

        void write(DataOutput out) throws IOException {
            out.writeLong(count);
            Fields.writeBytes(out, sum.toByteArray());
        }

        static RowDigest read(DataInput in) throws IOException {
            var part = new RowDigest();
            part.count = in.readLong();
            part.sum = new BigInteger(Fields.readBytes(in));
            return part;
        }

        long count() {
            return count;
        }

        long read() {
            return count + skipped;
        }

        String value() {
            return Blobs.digest(Codec.encode(this::write));
        }
    }

    /// Files by path, in the order that gives the same bytes on every JVM.
    static byte[] encodeFiles(SortedMap<String, byte[]> files) {
        return Codec.encode(out -> {
            out.writeInt(files.size());
            for (var file : files.entrySet()) {
                out.writeUTF(file.getKey());
                Fields.writeBytes(out, file.getValue());
            }
        });
    }

    static Map<String, byte[]> decodeFiles(byte[] bytes) {
        return Codec.decodeExact(bytes, in -> {
            var files = new HashMap<String, byte[]>();
            for (int i = BoundedInput.count(in, 6); i > 0; i--) files.put(in.readUTF(), Fields.readBytes(in));
            return files;
        });
    }
}
