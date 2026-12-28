package io.fginc.legio.echo;

import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

public final class FailedStart implements MemberService {
    static final Capability FAIL = new Capability("test.failure", 1);
    static final AtomicInteger CLOSED = new AtomicInteger();

    @Override
    public Capability capability() {
        return FAIL;
    }

    @Override
    public void start(Clock clock, Executor executor) {
        throw new IllegalStateException("Start fixture");
    }

    @Override
    public byte[] handle(Request request) {
        throw new AssertionError("Not ready");
    }

    @Override
    public void close() {
        CLOSED.incrementAndGet();
    }
}
