package io.fginc.legio.sql;

import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory.Capability;

/// Advertises support for SQL tasks on Dataset executors.
public final class SqlCapability implements Connector {
    static final Capability CAPABILITY = new Capability("dataset.sql", 1);

    /// For discovery by [java.util.ServiceLoader].
    public SqlCapability() {}

    @Override
    public Capability service() {
        return Datasets.SERVICE;
    }

    @Override
    public Capability capability() {
        return CAPABILITY;
    }
}
