package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.InetAddress;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class SignInLimitTest {
    @Test
    void backoffExpiresAndDoesNotGrowOnRefusedRequests() throws Exception {
        var limit = new SignInLimit(null);
        var peer = InetAddress.getLoopbackAddress();
        long now = 0;
        for (int i = 0; i < 9; i++) limit.failed(peer, now);
        for (int delay : new int[] {1, 2, 4, 8, 16, 30, 30}) {
            assertEquals(0, limit.retryAfter(peer, now));
            limit.failed(peer, now);
            assertEquals(delay, limit.retryAfter(peer, now));
            assertEquals(0, limit.retryAfter(InetAddress.getByName("192.0.2.1"), now));
            now += TimeUnit.SECONDS.toNanos(delay);
            assertEquals(1, limit.retryAfter(peer, now - 1));
        }
        limit.failed(peer, now);
        limit.clear(peer);
        assertEquals(0, limit.retryAfter(peer, now));
        for (int i = 0; i < 10; i++) limit.failed(peer, now);
        assertEquals(1, limit.retryAfter(peer, now));
        now += TimeUnit.MINUTES.toNanos(1);
        limit.failed(peer, now);
        assertEquals(0, limit.retryAfter(peer, now));
    }
}
