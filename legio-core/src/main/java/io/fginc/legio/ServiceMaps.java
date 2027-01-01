package io.fginc.legio;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.internal.data.MapOperation;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.List;

/// Operations on a trusted service's reserved maps. Conditional writes preserve the
/// distinction between an unknown outcome and a definitive refusal.
public final class ServiceMaps {
    private final Maps maps;
    private final io.fginc.legio.internal.node.Node node;
    private final String prefix;
    private final String dataPrefix;
    private final Capability service;

    ServiceMaps(io.fginc.legio.internal.node.Node node, Capability service) {
        this.maps = node.maps();
        this.node = node;
        prefix = service.controlPrefix();
        this.service = service;
        dataPrefix = service.dataPrefix();
    }

    static boolean reserved(String name) {
        return name.startsWith(Capability.DATA_PREFIX) || name.startsWith(Capability.CONTROL_PREFIX);
    }

    private String checked(String name) {
        if (!name.startsWith(prefix)) throw new IllegalArgumentException("Outside namespace " + prefix);
        return name;
    }

    public <K, V> LegioMap<K, V> systemMap(String name) {
        return new LegioMap<>(checked(name), maps, MemberContext.systemFormat());
    }

    /// Reserved service data subject to normal maintenance admission, unlike control records.
    public <K, V> LegioMap<K, V> dataMap(String name) {
        return new LegioMap<>(dataPrefix + name, maps, MemberContext.systemFormat());
    }

    /// Raw service data stays subject to user-write admission, including maintenance.
    public byte[] readData(String name, byte[] key) {
        return maps.invoke(dataPrefix + name, key, new MapOperation.Get()).value();
    }

    public boolean compareData(String name, byte[] key, byte[] expected, byte[] update) {
        MapOperation change = expected == null
                ? new MapOperation.PutIfAbsent(update, 0)
                : new MapOperation.ReplaceIf(expected, update);
        return maps.invokeConditional(dataPrefix + name, key, change).flag();
    }

    public io.fginc.legio.spi.EntryCommand.Reply execute(
            String name, byte[] key, io.fginc.legio.spi.EntryCommand command) {
        var op = new MapOperation.Extension(service, command);
        var result = op.isRead()
                ? maps.invoke(dataPrefix + name, key, op)
                : maps.invokeConditional(dataPrefix + name, key, op);
        return new io.fginc.legio.spi.EntryCommand.Reply(result.value(), result.flag());
    }

    /// Declares a map of the service's data that holds many objects, each destroyed on its own with
    /// [#destroyObject]. The same on every member, when it binds.
    /// @param objectOf the object that a key belongs to
    public void holdsObjects(String name, java.util.function.UnaryOperator<byte[]> objectOf) {
        node.holdsObjects(dataPrefix + name, objectOf);
    }

    /// Removes the object's entries for good: a copy that comes back with some of them loses them, even those
    /// written later on its side.
    /// @param spread whether the object has entries under several keys, else its one key is `object`
    /// @return whether it had an entry
    public boolean destroyObject(String name, byte[] object, boolean spread) {
        return maps.destroy(dataPrefix + name, object, spread);
    }

    /// Checks that a destruction is possible now, for a structure that the service replicates itself.
    /// @throws io.fginc.legio.api.LegioException when a data member does not know destructions, or refuses them
    public void requireDestruction() {
        maps.requireDestruction(dataPrefix);
    }

    /// An object of a declared map: its live entries, and the bytes of their keys and values.
    public record DataObject(byte[] object, long entries, long bytes) {}

    /// @param complete whether every partition was counted
    public record DataObjects(boolean complete, List<DataObject> objects) {}

    /// The objects of a map declared with [#holdsObjects], or the only one named if not null.
    public DataObjects dataObjects(String name, byte[] object) {
        var counts = maps.objects(dataPrefix + name, object);
        return new DataObjects(
                counts.complete(),
                counts.objects().stream()
                        .map(o -> new DataObject(o.object(), o.entries(), o.bytes()))
                        .toList());
    }

    /// Follows one entry of the service's data. Calls come one at a time, in the order of the changes, on a
    /// thread of their own.
    public interface DataListener {
        /// Each value is null when the entry is absent, or is what [io.fginc.legio.spi.EntryCommand#change] kept.
        ///
        /// @param before the value before
        /// @param after the value after
        void changed(byte[] before, byte[] after);

        /// @param count changes that will not come, -1 when unknown
        void lost(long count);
    }

    /// Listens to the changes that the primaries make to this entry, from any member. Returns once every data
    /// member knows the listener.
    /// @throws io.fginc.legio.api.LegioException when one of them did not answer within `operationTimeout`
    public ListenerRegistration listenData(String name, byte[] key, DataListener listener) {
        var filter = new Maps.EventFilter.Key(key);
        var subscription = maps.subscribe(dataPrefix + name, filter, true, new Maps.EventSink() {
            @Override
            public void event(Maps.Event event) {
                listener.changed(event.oldValue(), event.newValue());
            }

            @Override
            public void lost(int partition, long count) {
                listener.lost(count);
            }
        });
        return subscription::close;
    }

    /// The primary's answer to an atomic change, including the previous value for a conflicting insert.
    public record Change(boolean applied, byte[] previous) {}

    /// Null expected inserts if absent. Null update removes a matching value.
    public Change exchange(Consistency level, String name, byte[] key, byte[] expected, byte[] update) {
        MapOperation change = expected == null
                ? new MapOperation.PutIfAbsent(java.util.Objects.requireNonNull(update))
                : update == null ? new MapOperation.RemoveIf(expected) : new MapOperation.ReplaceIf(expected, update);
        var result = maps.invoke(level, checked(name), key, change);
        return new Change(result.flag(), result.value());
    }

    public enum Failure {
        SUPERSEDED,
        PARTIAL,
        REFUSED,
        RETRYABLE,
        OTHER
    }

    /// Preserve the primary's distinction between a partial write and a safe retry.
    public static Failure classify(io.fginc.legio.api.LegioException cause) {
        if (cause instanceof Maps.SupersededException) return Failure.SUPERSEDED;
        if (cause instanceof Maps.ReadOnlyException) return Failure.RETRYABLE;
        if (cause instanceof Maps.NotEnoughCopiesException copies) {
            if (copies.applied()) return Failure.PARTIAL;
            return copies.refused() ? Failure.REFUSED : Failure.RETRYABLE;
        }
        return Failure.OTHER;
    }

    /// Tie-breaker for divergent copies of a control record. Must not block.
    public void settleWith(String name, java.util.Comparator<byte[]> order) {
        node.settleWith(checked(name), order::compare);
    }

    /// Told what changes in the entries of a control map that this member is primary for, in order, one call at
    /// a time. Keep the calls short.
    public interface PrimaryListener {
        /// This member wrote or removed the entry, as its primary.
        void changed(byte[] key);

        /// The entries of the partition may have changed without a call to [#changed]: this member just became
        /// its primary, merged another copy into its own, cleared it, or this listener fell behind. Read them
        /// again. Nothing says that the member stops being the primary.
        void unsure(int partition);
    }

    /// Follows the entries of a control map that this member is primary for, without the network.
    public ListenerRegistration listenPrimary(String name, PrimaryListener listener) {
        var subscription = maps.subscribe(checked(name), true, false, new Maps.EventSink() {
            @Override
            public void event(Maps.Event event) {
                listener.changed(event.key());
            }

            @Override
            public void lost(int partition, long count) {
                listener.unsure(partition);
            }

            @Override
            public void reset(int partition, long epoch) {
                listener.unsure(partition);
            }
        });
        return subscription::close;
    }

    public int partitionOf(String name, byte[] key) {
        return maps.partitionOf(checked(name), key);
    }

    public void clear(String name) {
        maps.clear(checked(name));
    }

    public byte[] get(String name, byte[] key) {
        return maps.invoke(checked(name), key, new MapOperation.Get()).value();
    }

    public byte[] primary(String name, byte[] key) {
        return maps.readPrimary(null, checked(name), key).value();
    }

    public long countPresent(String name, List<byte[]> keys) {
        return maps.invokeAll(null, checked(name), keys, new MapOperation.Get()).stream()
                .filter(r -> r.value() != null)
                .count();
    }

    public void deleteAll(String name, List<byte[]> keys) {
        maps.invokeAll(null, checked(name), keys, new MapOperation.Delete());
    }

    public void set(Consistency level, String name, byte[] key, byte[] value, long ttl) {
        maps.invoke(level, checked(name), key, new MapOperation.Set(value, ttl));
    }

    public boolean compareAndSet(String name, byte[] key, byte[] expected, byte[] value, long ttl) {
        MapOperation op = expected == null
                ? new MapOperation.PutIfAbsent(value, ttl)
                : new MapOperation.ReplaceIf(expected, value, ttl);
        return maps.invokeConditional(checked(name), key, op).flag();
    }
}
