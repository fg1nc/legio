package io.fginc.legio.spi;

import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executor;

/// A trusted extension installed via [java.util.ServiceLoader]. Each member discovers
/// its own instances. Constructors and declarations must have no side effects. Only
/// explicitly requested services and their dependencies are started. Submission-only engines stay local.
public interface MemberService extends AutoCloseable {
    /// The protocol implemented by this instance.
    Capability capability();

    /// Local services required before this service can start.
    default List<Capability> requires() {
        return List.of();
    }

    /// Called once after joining, before accepting requests. Use the supplied clock
    /// and executor for work that needs to run under deterministic simulation.
    default void start(Clock clock, Executor executor) {}

    /// An operation in this service's namespace. The request id is local to the caller
    /// process and is for correlation only. The timeout is a budget, not cancellation.
    record Request(long id, String operation, Duration timeout, byte[] payload) {}

    /// Handles concurrent calls from cluster peers. Validate the operation and its bytes
    /// before applying effects. Return non-null bytes. Exceptions do not imply rollback.
    byte[] handle(Request request);

    /// Reports work continuing beyond a handler, for the maintenance check.
    default boolean busy() {
        return false;
    }

    /// Releases resources, including after a partially failed start.
    @Override
    default void close() {}
}
