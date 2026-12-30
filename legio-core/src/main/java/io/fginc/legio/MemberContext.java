package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.engine.TaskFailure;
import io.fginc.legio.internal.node.EngineBinaryMaps;
import io.fginc.legio.internal.node.Node;
import io.fginc.legio.internal.serial.AffinityFrame;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.*;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.*;

/// Member-scoped facilities for trusted Java services and their submitting clients.
/// No global lookup. Serialization, task filtering and virtual time follow this member.
public final class MemberContext {
    /**
     * The future handed to the application: completes from {@code inner}, and cancels
     * {@code inner} (which stops the remote task) when the application completes it first. Results and
     * errors are read with the classes of the application that calls this method, if any.
     */
    private static <T, R> CompletableFuture<R> link(
            CompletableFuture<T> inner, Function<T, R> decode, io.fginc.legio.internal.serial.SerialFilter filter) {
        CompletableFuture<R> outer = new CompletableFuture<>();
        Applications.Classes classes = Applications.current();
        inner.whenComplete((value, error) -> {
            if (error != null) {
                outer.completeExceptionally(classes.get(() -> translate(error, filter)));
                return;
            }
            try {
                outer.complete(classes.get(() -> decode.apply(value)));
            } catch (RuntimeException e) {
                outer.completeExceptionally(e);
            }
        });
        outer.whenComplete((value, error) -> {
            if (error != null) {
                inner.cancel(true);
            }
        });
        return outer;
    }

    /** The exception the task threw, deserialized, when possible. */
    private static Throwable translate(Throwable error, io.fginc.legio.internal.serial.SerialFilter filter) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof TaskFailure failure) {
            if (failure.exception() != null) {
                try {
                    return (Throwable) TaskCodec.decode(failure.exception(), filter);
                } catch (Exception | LinkageError e) {
                    // the exception class is not known here: report its text
                }
            }
            return new LegioException("Task failed: " + failure.getMessage());
        }
        return cause;
    }

    /// Optional Java operations available to callers without enabling a local worker.
    public interface Operations {
        Applications applications(LegioNode member);

        io.fginc.legio.api.Compute compute(LegioNode member);
    }

    /// An engine can publish its own views after binding, before the member joins.
    public interface Attachment extends EngineHost.Engine {
        List<?> attach(LegioNode member);

        /// Start background work after membership and the local service registry are ready.
        default void joined() {}
    }
    /// A trusted service task returning an already encoded value.
    public interface BinaryTask extends Serializable {
        byte[] call(LegioNode member) throws Exception;
    }

    private final Node node;

    private MemberContext(Node node) {
        this.node = node;
    }

    public static MemberContext of(LegioNode member) {
        return new MemberContext(member.node());
    }

    public <T extends EngineHost.Engine> T engine(Class<T> type) {
        for (var engine : node.engines()) if (type.isInstance(engine)) return type.cast(engine);
        return null;
    }

    public record Side(boolean allowed, String suspended, boolean settled) {}

    public Side side() {
        var side = node.side();
        return new Side(side.allowed(), side.suspended(), side.settled());
    }

    public void watchSide() {
        node.watchSide();
    }

    /// Installs or drops a local secondary index after validating its map and path.
    public void changeIndex(String map, String path, MapConfig.IndexType type) {
        if (map.isBlank() || map.startsWith(LegioConfig.RESERVED_MAP_PREFIX))
            throw new IllegalArgumentException("Invalid map");
        QuerySupport.require().validate(path);
        node.changeIndex(map, path, type);
    }

    public int backupCount() {
        return node.config().backupCount();
    }

    public String newId() {
        return node.newId();
    }

    public long timestamp() {
        return node.timestamp();
    }

    public static long physicalMillis(long timestamp) {
        return io.fginc.legio.internal.time.HybridClock.physicalMillis(timestamp);
    }

    public String clusterName() {
        return node.clusterName();
    }

    public Member self() {
        return node.self();
    }

    public boolean isRunning() {
        return node.isRunning();
    }

    public int partitionCount() {
        return node.partitionCount();
    }

    public Clock clock() {
        return node.clock();
    }

    public ServiceScheduler scheduler() {
        return node.scheduler();
    }

    public Serializer serializer() {
        return node.serializer();
    }

    public boolean builtInSerializer() {
        return node.serializer() instanceof DefaultSerializer;
    }

    public static Serializer systemFormat() {
        return new DefaultSerializer(List.of(), Map.of(), false);
    }

    /** @throws LegioException when {@code mapName} is encrypted: tasks cannot read it */
    public void requireReadable(String mapName) {
        if (ServiceMaps.reserved(mapName)) {
            throw new IllegalArgumentException("Reserved map name: " + mapName);
        }
        if (node.encrypted(mapName)) {
            throw new LegioException("Map '" + mapName + "' is encrypted: computing on the members needs its key,"
                    + " which never leaves the JVMs that use the map; not supported. Read the entries in this JVM.");
        }
    }

    /// Atomic text edit for a storage-only primary. The result is empty for an absent entry
    /// and prefixed with '+' for a present value, including the empty string.
    public static EntryProcessor<String, String, String> textEdit(io.fginc.legio.api.Compute.Processor edit) {
        if (edit.value() != null) io.fginc.legio.api.TextEntries.value(edit.value());
        return new JavaEntryProcessors.TextEdit(edit.mutation(), edit.value());
    }

    public static byte[] encodeTask(Serializable value) {
        return TaskCodec.encode(value);
    }

    public Object decodeTask(byte[] bytes) throws IOException, ClassNotFoundException {
        return TaskCodec.decode(bytes, node.serialFilter());
    }

    public Object decodeTask(byte[] bytes, UnaryOperator<Object> resolve) throws IOException, ClassNotFoundException {
        return TaskCodec.decode(bytes, node.serialFilter(), resolve);
    }

    public <T, R> CompletableFuture<R> link(CompletableFuture<T> task, Function<T, R> decode) {
        return link(task, decode, node.serialFilter());
    }

    public static byte[] frame(int hash, byte[] key) {
        return AffinityFrame.frame(hash, key);
    }

    public static byte[] unframe(byte[] stored) {
        return AffinityFrame.key(stored);
    }

    public BinaryMaps binaryMaps(Capability capability) {
        return new EngineBinaryMaps(node.maps(), capability);
    }

    /// The bytes an application map stores, for a service that has its own formats. A key is what
    /// [StoredKeys#encode] gives and a value what the serializer wrote. Each call gives another handle.
    ///
    /// @throws IllegalArgumentException if the name is reserved
    public LegioMap<byte[], byte[]> storedMap(String name) {
        if (ServiceMaps.reserved(name)) throw new IllegalArgumentException("Reserved map name: " + name);
        return new LegioMap<>(name, node.maps(), STORED);
    }

    private static final Serializer STORED = new Serializer() {
        @Override
        public byte[] toBytes(Object value) {
            return (byte[]) value;
        }

        @Override
        public Object fromBytes(byte[] bytes) {
            return bytes;
        }
    };

    public LegioConfig.StoragePolicy storagePolicy(String name) {
        return node.config().storagePolicy(name);
    }

    public ServiceMaps maps(Capability capability) {
        return new ServiceMaps(node, capability);
    }

    /// Fixed consensus voters configured on this member. Empty when they are chosen automatically.
    public List<String> voters() {
        return node.config().cpVoters();
    }

    /// Names of the application types of the built-in serializer: registered records and enums with
    /// their IDs, and the classes of its [io.fginc.legio.spi.TypeSerializer]s.
    public record Formats(SortedMap<String, Integer> types, SortedSet<String> codecs, boolean javaSerialization) {}

    /// The formats this member writes its maps with.
    /// @throws IllegalStateException with a custom [Serializer], whose types have no name here
    public Formats formats() {
        if (!builtInSerializer()) throw new IllegalStateException("A custom serializer cannot be described");
        var types = new TreeMap<String, Integer>();
        node.config().registeredTypes().forEach((type, id) -> types.put(type.getName(), id));
        var codecs = new TreeSet<String>();
        node.config()
                .typeSerializers()
                .forEach(codec -> codecs.add(codec.getClass().getName()));
        return new Formats(types, codecs, node.config().javaSerialization());
    }

    /// The built-in serializer with these formats, whose classes come from `loader` instead of this
    /// member. Each codec class needs a public no-argument constructor.
    public Serializer serializer(Formats formats, ClassLoader loader) {
        try {
            var types = new HashMap<Class<?>, Integer>();
            for (var type : formats.types().entrySet())
                types.put(Class.forName(type.getKey(), false, loader), type.getValue());
            var codecs = new ArrayList<TypeSerializer<?>>();
            for (String codec : formats.codecs())
                codecs.add((TypeSerializer<?>)
                        Class.forName(codec, true, loader).getConstructor().newInstance());
            return new DefaultSerializer(codecs, types, formats.javaSerialization(), node.serialFilter());
        } catch (ReflectiveOperationException | ClassCastException e) {
            throw new LegioException("Cannot load the serializers of an application: " + e, e);
        }
    }
}
