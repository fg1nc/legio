package io.fginc.legio.engine;

import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import java.util.List;

/// Scoped binary operations, including client-side encryption when configured.
/// A null consistency level means the default for this map.
public interface BinaryMaps {
    /// Reserved address space. A service can use its root for unscoped data.
    String PREFIX = "__legio.binary:";

    /// A map named BLOCKS directly under a scope uses the member's block store.
    /// Other maps in that scope share its encryption policy and use ordinary storage.
    String BLOCKS = "@blocks";

    /// Append /scope/name to select a storage policy. Neither segment may contain a slash.
    static String namespace(io.fginc.legio.spi.ServiceDirectory.Capability service) {
        return PREFIX + service.name();
    }

    byte[] get(Consistency level, String map, byte[] key);

    void set(Consistency level, String map, byte[] key, byte[] value);

    boolean delete(Consistency level, String map, byte[] key);
    /// Null expected means absent. Null value removes a matching entry.
    boolean compareAndSet(Consistency level, String map, byte[] key, byte[] expected, byte[] value);

    List<EngineHost.KeyValue> entries(String map);

    long size(String map);

    /// Distinguish stale retries from missing acknowledgements and definitive refusals.
    enum Failure {
        SUPERSEDED,
        UNCONFIRMED,
        OTHER
    }

    Failure classify(LegioException failure);
}
