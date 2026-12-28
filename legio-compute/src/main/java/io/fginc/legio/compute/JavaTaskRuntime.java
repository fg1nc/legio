package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.EngineHost.KeyValue;
import io.fginc.legio.spi.Serializer;
import java.util.List;
import java.util.Map;

/**
 * Runs {@link Mandatum} tasks and {@link PartitionMapper}s on this node: Java serialization for
 * the code, the node's {@link Serializer} for map entries and results. A mapper deployed with {@link Applications#mapper} runs with its application's classes, map
 * values included.
 */
final class JavaTaskRuntime implements TaskRuntime, TaskContext {

    private final LegioNode legio;
    private final Serializer serializer;

    JavaTaskRuntime(LegioNode legio, Serializer serializer) {
        this.legio = legio;
        this.serializer = serializer;
    }

    @Override
    public byte[] call(byte[] task) throws Exception {
        Object decoded = MemberContext.of(legio).decodeTask(task);
        if (decoded instanceof MemberContext.BinaryTask binary) return binary.call(legio);
        return encodeResult(((Mandatum<?>) decoded).call(this));
    }

    @Override
    public PartitionFunction partitionFunction(byte[] function) throws Exception {
        Object decoded = MemberContext.of(legio).decodeTask(function);
        if (decoded instanceof Deployments.DeployedMapper<?, ?, ?> deployed) {
            Applications.Classes classes = legio.applications().classes(deployed.application());
            PartitionMapper<Object, Object, ?> mapper =
                    classes.run(() -> cast(MemberContext.of(legio).decodeTask(deployed.bytes())));
            return entries -> classes.run(() -> map(mapper, entries));
        }
        PartitionMapper<Object, Object, ?> mapper = cast(decoded);
        return entries -> map(mapper, entries);
    }

    /** Runs {@code mapper} over one partition: keys and values decoded lazily, with the thread's context class loader. */
    private byte[] map(PartitionMapper<Object, Object, ?> mapper, List<KeyValue> entries) throws Exception {
        return encodeResult(mapper.map(entries.stream()
                .map(e -> Map.entry(StoredKeys.decode(serializer, e.key()), serializer.fromBytes(e.value())))));
    }

    @SuppressWarnings("unchecked")
    private static PartitionMapper<Object, Object, ?> cast(Object decoded) {
        if (!(decoded instanceof PartitionMapper<?, ?, ?> mapper)) {
            throw new LegioException(
                    "Not a partition mapper: " + decoded.getClass().getName());
        }
        return (PartitionMapper<Object, Object, ?>) mapper;
    }

    @Override
    public byte[] encodeError(Throwable error) {
        try {
            return MemberContext.encodeTask(error);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private byte[] encodeResult(Object result) {
        return result == null ? null : serializer.toBytes(result);
    }

    // --- TaskContext: the same for every task of this node ------------------------------------

    @Override
    public LegioNode legio() {
        return legio;
    }

    @Override
    public Member member() {
        return legio.localMember();
    }

    @Override
    public <K, V> LegioMap<K, V> map(String name) {
        MemberContext.of(legio).requireReadable(name);
        return legio.memberMap(name);
    }
}
