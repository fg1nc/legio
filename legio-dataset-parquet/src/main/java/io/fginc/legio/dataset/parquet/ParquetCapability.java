package io.fginc.legio.dataset.parquet;

import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.Set;

/// Advertises support for Parquet tasks on Dataset executors.
public final class ParquetCapability implements Connector {
    static final Capability CAPABILITY = new Capability("dataset.parquet", 1);

    /// For discovery by [java.util.ServiceLoader].
    public ParquetCapability() {}

    @Override
    public Capability service() {
        return Datasets.SERVICE;
    }

    @Override
    public Capability capability() {
        return CAPABILITY;
    }

    static Set<Capability> required(String location) {
        return location.regionMatches(true, 0, "legio:", 0, 6)
                ? Set.of(CAPABILITY, new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1))
                : Set.of(CAPABILITY);
    }
}
