package io.fginc.legio.batch;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.MemberContext.Formats;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.batch.internal.CodeLoader;
import io.fginc.legio.batch.internal.DiskAnswer;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Serializer;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/// Everything a durable batch depends on, by value or by digest. Two equal submissions encode to the
/// same bytes, whose SHA-256 is the definition of the batch.
///
/// @param sources snapshots by the name under which the function reads them
/// @param packages packages of Legio the code sees besides those of every batch, see [CodeLoader]
record Plan(
        long start,
        long end,
        byte[] function,
        String code,
        SortedMap<String, Snapshot> sources,
        Formats formats,
        Batch.Credits credits,
        String output,
        List<String> readers,
        List<String> controllers,
        long retentionMillis,
        List<String> packages) {
    private static final int FORMAT = 0x4c445001;
    /// The same, followed by the packages and the names of the sources, which an ordinary batch does not
    /// choose.
    private static final int OF_A_PARENT = 0x4c445002;
    static final String KIND = "plan";
    static final String CODE = "code";

    /// @param sources as in the plan, for a parent, or null to read each snapshot under the name of its map
    static Plan of(
            DurableBatch<?> batch,
            byte[] function,
            Formats formats,
            Map<String, Snapshot> sources,
            Collection<String> packages) {
        return new Plan(
                batch.fromInclusive(),
                batch.toExclusive(),
                function,
                batch.code().digest(),
                sources == null ? byMap(batch.sources()) : new TreeMap<>(sources),
                formats,
                batch.credits(),
                batch.outputMap(),
                List.copyOf(new TreeSet<>(batch.readers())),
                List.copyOf(new TreeSet<>(batch.controllers())),
                batch.resultRetention().toMillis(),
                List.copyOf(new TreeSet<>(packages)));
    }

    private static SortedMap<String, Snapshot> byMap(Collection<Snapshot> sources) {
        var byMap = new TreeMap<String, Snapshot>();
        for (var source : sources) byMap.put(source.map(), source);
        return byMap;
    }

    /// Whether the bytes of an ordinary batch say everything. Those bytes, hence its digest, never change.
    private boolean ordinary() {
        return packages.isEmpty()
                && sources.entrySet().stream()
                        .allMatch(source ->
                                source.getKey().equals(source.getValue().map()));
    }

    Duration retention() {
        return Duration.ofMillis(retentionMillis);
    }

    byte[] encode() {
        boolean ordinary = ordinary();
        return Codec.encode(out -> {
            out.writeInt(ordinary ? FORMAT : OF_A_PARENT);
            out.writeLong(start);
            out.writeLong(end);
            Fields.writeBytes(out, function);
            out.writeUTF(code);
            out.writeInt(sources.size());
            for (var source : sources.values()) source.write(out);
            out.writeInt(formats.types().size());
            for (var type : formats.types().entrySet()) {
                out.writeUTF(type.getKey());
                out.writeInt(type.getValue());
            }
            write(out, formats.codecs());
            out.writeBoolean(formats.javaSerialization());
            out.writeInt(credits.maxPackets());
            out.writeLong(credits.maxBytes());
            out.writeInt(credits.maxReplyBytes());
            out.writeUTF(output);
            write(out, readers);
            write(out, controllers);
            out.writeLong(retentionMillis);
            if (ordinary) return;
            write(out, packages);
            write(out, sources.keySet());
        });
    }

    static Plan decode(byte[] bytes) {
        return Codec.decodeExact(bytes, in -> {
            int format = in.readInt();
            if (format != FORMAT && format != OF_A_PARENT) throw new IOException("Unsupported durable batch format");
            long start = in.readLong();
            long end = in.readLong();
            byte[] function = Fields.readBytes(in);
            String code = in.readUTF();
            var snapshots = snapshots(in);
            var formats = formats(in);
            var credits = new Batch.Credits(in.readInt(), in.readLong(), in.readInt());
            String output = in.readUTF();
            var readers = names(in);
            var controllers = names(in);
            long retentionMillis = in.readLong();
            var packages = format == FORMAT ? List.<String>of() : names(in);
            return new Plan(
                    start,
                    end,
                    function,
                    code,
                    format == FORMAT ? byMap(snapshots) : named(names(in), snapshots),
                    formats,
                    credits,
                    output,
                    readers,
                    controllers,
                    retentionMillis,
                    packages);
        });
    }

    private static SortedMap<String, Snapshot> named(List<String> names, List<Snapshot> snapshots) throws IOException {
        if (names.size() != snapshots.size()) throw new IOException("A source has no name");
        var named = new TreeMap<String, Snapshot>();
        for (int i = 0; i < names.size(); i++) named.put(names.get(i), snapshots.get(i));
        return named;
    }

    private static void write(DataOutput out, Collection<String> names) throws IOException {
        out.writeInt(names.size());
        for (String name : names) out.writeUTF(name);
    }

    private static List<String> names(DataInput in) throws IOException {
        var names = new ArrayList<String>();
        for (int i = BoundedInput.count(in, 2); i > 0; i--) names.add(in.readUTF());
        return List.copyOf(names);
    }

    private static List<Snapshot> snapshots(DataInput in) throws IOException {
        var sources = new ArrayList<Snapshot>();
        for (int i = BoundedInput.count(in, 14); i > 0; i--) sources.add(Snapshot.read(in));
        return List.copyOf(sources);
    }

    private static Formats formats(DataInput in) throws IOException {
        var types = new TreeMap<String, Integer>();
        for (int i = BoundedInput.count(in, 6); i > 0; i--) types.put(in.readUTF(), in.readInt());
        return new Formats(types, new TreeSet<>(names(in)), in.readBoolean());
    }

    /// A plan ready to run on a member, with its own class loader.
    record Opened<T>(
            Plan plan,
            ObjectStore store,
            CodeLoader loader,
            Serializer format,
            DurableBatch.Function<T> function,
            DurableBatch.Sources sources) {

        /// Checks the code and each snapshot entry by entry, before an attempt relies on them. Waits for
        /// the copies it needs.
        void checkArtifacts() throws InterruptedException {
            Blobs.confirmed(() -> store.get(CODE, plan.code()));
            for (var source : plan.sources().values()) {
                Blobs.confirmed(() -> {
                    store.check(source, (key, value) -> {});
                    return null;
                });
            }
        }

        /// Checks the snapshots, reading every key and value with the frozen classes.
        void readSources() throws Exception {
            loader.run(() -> {
                for (var source : plan.sources().values()) {
                    BiConsumer<byte[], byte[]> read = (key, value) -> {
                        provided(source, format.fromBytes(key));
                        provided(source, format.fromBytes(value));
                    };
                    store.check(source, read);
                }
                return null;
            });
        }

        private void provided(Snapshot source, Object value) {
            if (value != null && !loader.provides(value.getClass())) {
                throw new IllegalArgumentException("Snapshot " + source.name() + " holds "
                        + value.getClass().getName() + ", which is not in the frozen code");
            }
        }
    }

    /// Loads the code, the function and the formats of this plan on `node`.
    @SuppressWarnings("unchecked")
    <T> Opened<T> open(LegioNode node, ObjectStore store) {
        var local = MemberContext.of(node);
        var loader = new CodeLoader(ObjectStore.decodeFiles(store.get(CODE, code)), packages);
        try {
            return loader.run(() -> {
                Object decoded = local.decodeTask(function, object -> {
                    if (object != null && !loader.provides(object.getClass())) {
                        throw new IllegalArgumentException(object.getClass().getName() + " is not in the frozen code");
                    }
                    return object;
                });
                var format = local.serializer(formats, loader);
                Map<String, DurableBatch.Source<?, ?>> opened = new HashMap<>();
                sources.forEach((name, source) -> opened.put(name, new Rows<>(source, store.copy(source), format)));
                var frozen = Map.copyOf(opened);
                return new Opened<>(
                        this, store, loader, format, (DurableBatch.Function<T>) decoded, new DurableBatch.Sources() {
                            @Override
                            public <K, V> DurableBatch.Source<K, V> map(String map) {
                                var source = frozen.get(map);
                                if (source == null) {
                                    throw new FrozenInputError("Map '" + map + "' was not frozen for this batch", null);
                                }
                                return (DurableBatch.Source<K, V>) source;
                            }
                        });
            });
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception | LinkageError failure) {
            throw new IllegalArgumentException("Cannot load the function from the frozen code: " + failure, failure);
        }
    }

    /// Lookups write a key with the frozen formats, which give the bytes the source map stored.
    private record Rows<K, V>(Snapshot snapshot, LegioMap<byte[], byte[]> rows, Serializer format)
            implements DurableBatch.Source<K, V> {
        private <R> R read(Supplier<R> action) {
            try {
                return action.get();
            } catch (RuntimeException failure) {
                throw new FrozenInputError("Cannot read snapshot " + snapshot.name() + ": " + failure, failure);
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public V get(K key) {
            return read(() -> {
                byte[] value = rows.get(format.toBytes(key));
                if (value == null) requireWhole();
                return value == null ? null : (V) format.fromBytes(value);
            });
        }

        /// An absent key is an answer only while the copy has all its entries.
        private void requireWhole() {
            int found = rows.size();
            if (found != snapshot.entries()) {
                throw new IllegalStateException(found + " of " + snapshot.entries() + " entries");
            }
        }

        @Override
        public long size() {
            return snapshot.entries();
        }

        @Override
        @SuppressWarnings("unchecked")
        public void forEach(BiConsumer<? super K, ? super V> visitor) {
            read(() -> {
                requireWhole();
                return null;
            });
            var entries = read(() -> rows.entrySet().iterator());
            long seen = 0;
            while (read(entries::hasNext)) {
                var entry = read(entries::next);
                K key = read(() -> (K) format.fromBytes(entry.getKey()));
                V value = read(() -> (V) format.fromBytes(entry.getValue()));
                visitor.accept(key, value);
                seen++;
            }
            if (seen != snapshot.entries()) {
                throw new FrozenInputError(
                        "Snapshot " + snapshot.name() + " gave " + seen + " of " + snapshot.entries() + " entries",
                        null);
            }
        }
    }

    /// What travels with each packet: the address of the plan and the versions it was accepted with.
    /// A member opens the plan once, and waits for the copies it needs: a machine that stops makes some
    /// incomplete for a moment.
    record Frozen<T>(String objects, String digest, String environment) implements Batch.Bindable<T> {
        Opened<T> open(LegioNode node) throws InterruptedException {
            var engine = MemberContext.of(node).engine(BatchProvider.class);
            if (engine == null) throw new IllegalStateException("Enable Batch.COORDINATION on every compute member");
            return Blobs.confirmed(() -> engine.opened(objects + "\n" + digest, () -> {
                var store = new ObjectStore(node, objects);
                return Plan.decode(store.get(KIND, digest)).open(node, store);
            }));
        }

        @Override
        public Batch.Function<T> bind(LegioNode node) throws InterruptedException {
            if (!environment.equals(DiskAnswer.running())) {
                throw new IllegalStateException("Accepted with " + environment + ", this member runs "
                        + DiskAnswer.running() + ": finish the batch with the former version");
            }
            var opened = open(node);
            return index -> opened.loader().run(() -> opened.function().apply(index, opened.sources()));
        }

        @Override
        public T apply(long index) {
            throw new IllegalStateException("A frozen function runs on a member");
        }
    }
}
