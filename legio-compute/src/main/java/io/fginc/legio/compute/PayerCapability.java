package io.fginc.legio.compute;

import io.fginc.legio.engine.Compute;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory.Capability;

/// Workers that understand delegated task quotas and per-payer capacity probes.
public final class PayerCapability implements Connector {
    public static final Capability PAYER = new Capability("compute.payer", 1);

    @Override
    public Capability service() {
        return Compute.WORKER;
    }

    @Override
    public Capability capability() {
        return PAYER;
    }
}
