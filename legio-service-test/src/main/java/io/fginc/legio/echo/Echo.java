package io.fginc.legio.echo;

import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.concurrent.atomic.AtomicInteger;

/// A separate counter per member makes accidental singleton sharing observable.
public final class Echo implements MemberService {
    static final Capability ECHO = new Capability("test.echo", 1);
    private final AtomicInteger calls = new AtomicInteger();

    @Override
    public Capability capability() {
        return ECHO;
    }

    @Override
    public byte[] handle(Request request) {
        return switch (request.operation()) {
            case "echo" -> request.payload();
            case "count" -> new byte[] {(byte) calls.incrementAndGet()};
            default -> throw new IllegalArgumentException("Unknown echo operation");
        };
    }
}
