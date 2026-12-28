package io.fginc.legio.echo;

import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/// Test-only latch to hold a request across shutdown.
public final class HeldCall implements MemberService {
    static final Capability HOLD = new Capability("test.hold", 1);
    static final CountDownLatch ENTERED = new CountDownLatch(1);
    static final CountDownLatch RELEASE = new CountDownLatch(1);
    static final CountDownLatch CLOSED = new CountDownLatch(1);

    @Override
    public Capability capability() {
        return HOLD;
    }

    @Override
    public List<Capability> requires() {
        return List.of(Echo.ECHO);
    }

    @Override
    public byte[] handle(Request request) {
        ENTERED.countDown();
        try {
            if (!RELEASE.await(10, TimeUnit.SECONDS) || CLOSED.getCount() == 0) throw new IllegalStateException();
            return request.payload();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        CLOSED.countDown();
    }
}
