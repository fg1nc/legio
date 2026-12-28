package io.fginc.legio.spi;

import io.fginc.legio.spi.ServiceDirectory.Capability;

/// Describes code available to a local service. Discovered via [java.util.ServiceLoader].
/// A descriptor must be stateless and must not open resources. Its capability is advertised
/// only when its owning service is enabled. It cannot receive RPCs or activate a service.
public interface Connector {
    /// The service that can run tasks using this connector.
    Capability service();

    /// Exact connector contract, named under the service, e.g. "example.reader" for "example".
    Capability capability();
}
