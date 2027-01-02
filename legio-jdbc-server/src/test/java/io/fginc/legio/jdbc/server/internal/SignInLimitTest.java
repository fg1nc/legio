package io.fginc.legio.jdbc.server.internal;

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

    @Test
    void oneCounterPerIpv6NetworkAndPerIpv4Address() throws Exception {
        var limit = new SignInLimit(null);
        var first = InetAddress.getByName("2001:db8:0:1::1");
        var second = InetAddress.getByName("2001:db8:0:1::2");
        for (int i = 0; i < 10; i++) limit.failed(i % 2 == 0 ? first : second, 0);
        assertEquals(1, limit.retryAfter(first, 0));
        assertEquals(0, limit.retryAfter(InetAddress.getByName("2001:db8:0:2::1"), 0));
        limit.clear(second);
        assertEquals(0, limit.retryAfter(first, 0));
        var ipv4 = InetAddress.getByName("192.0.2.1");
        for (int i = 0; i < 10; i++) limit.failed(ipv4, 0);
        assertEquals(1, limit.retryAfter(ipv4, 0));
        assertEquals(0, limit.retryAfter(InetAddress.getByName("192.0.2.2"), 0));
    }

    @Test
    void failuresOfOtherSourcesNeverRefuseACaller() throws Exception {
        var limit = new SignInLimit(null);
        var caller = InetAddress.getByName("192.0.2.200");
        for (int i = 0; i < 100; i++) {
            limit.failed(InetAddress.getByName("198.51.100.1"), 0);
            limit.failed(InetAddress.getByName("198.51.100." + (i + 2)), 0);
            limit.failed(InetAddress.getByName("2001:db8:0:" + i + "::1"), 0);
        }
        assertEquals(30, limit.retryAfter(InetAddress.getByName("198.51.100.1"), 0));
        assertEquals(0, limit.retryAfter(caller, 0));
    }
}
