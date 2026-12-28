package io.fginc.legio.internal.node;

import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory.Target;
import java.time.Duration;

/// Sends a raw envelope from a process outside the cluster.
public final class TestCall {
    private TestCall() {}

    public static void register(Messenger stranger) {
        stranger.register(ServiceRegistry.Call.TYPE);
        stranger.register(ServiceRegistry.Reply.TYPE);
    }

    public static BoundedInput send(
            Messenger stranger, Scheduler scheduler, Address address, Target target, String operation, byte[] payload)
            throws Exception {
        var call = new ServiceRegistry.Call(
                target, 1L, operation, Duration.ofSeconds(5).toNanos(), payload);
        var reply = (ServiceRegistry.Reply) scheduler.await(stranger.request(address, call));
        return new BoundedInput(reply.payload());
    }
}
