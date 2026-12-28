package io.fginc.legio.dataset.jdbc;

import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory.Capability;

/// Advertises support for JDBC tasks on Dataset executors.
public final class JdbcCapability implements Connector {
    static final Capability CAPABILITY = new Capability("dataset.jdbc", 1);

    /// For discovery by [java.util.ServiceLoader].
    public JdbcCapability() {}

    @Override
    public Capability service() {
        return Datasets.SERVICE;
    }

    @Override
    public Capability capability() {
        return CAPABILITY;
    }
}
