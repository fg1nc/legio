package io.fginc.legio.jdbc.server.internal;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.concurrent.TimeUnit;

/** One instance per listener, around the final decision of all its authenticators. */
public final class SignInLimit extends Authenticator {
    private static final int MAX_PEERS = 4096;
    private static final int THRESHOLD = 10;
    private static final long EXPIRY = TimeUnit.MINUTES.toNanos(1);

    private record Failures(int count, long last) {}

    private final Authenticator delegate;
    private final LinkedHashMap<Object, Failures> failures = new LinkedHashMap<>();
    // The last 64 failures across all sources. A single success must not erase this history.
    private final long[] recent = new long[64];
    private int next;
    private boolean full;

    private static Object source(InetAddress peer) {
        // Keep IPv4 addresses distinct. For IPv6 only the first 64 bits identify the network.
        if (peer instanceof Inet6Address)
            return ByteBuffer.wrap(peer.getAddress()).getLong();
        return peer;
    }

    public SignInLimit(Authenticator delegate) {
        this.delegate = delegate;
    }

    @Override
    public Result authenticate(HttpExchange exchange) {
        InetAddress peer = exchange.getRemoteAddress().getAddress();
        long seconds = retryAfter(peer, System.nanoTime());
        if (seconds > 0) {
            exchange.getResponseHeaders().set("Retry-After", Long.toString(seconds));
            return new Failure(429);
        }
        // Never hold the lock while calling a sign-in extension. Only the final decision counts.
        Result result = delegate.authenticate(exchange);
        if (result instanceof Success) clear(peer);
        else if (result instanceof Failure f && f.getResponseCode() == 401) failed(peer, System.nanoTime());
        return result;
    }

    synchronized void clear(InetAddress peer) {
        failures.remove(source(peer));
    }

    synchronized long retryAfter(InetAddress peer, long now) {
        long global = full && now - recent[next] < TimeUnit.SECONDS.toNanos(1) ? 1 : 0;
        Failures previous = failures.get(source(peer));
        if (previous == null) return global;
        long elapsed = now - previous.last();
        if (elapsed >= EXPIRY) {
            failures.remove(source(peer));
            return global;
        }
        if (previous.count() < THRESHOLD) return global;
        long delay = Math.min(30, 1L << (previous.count() - THRESHOLD));
        return Math.max(global, delay - TimeUnit.NANOSECONDS.toSeconds(elapsed));
    }

    synchronized void failed(InetAddress peer, long now) {
        recent[next++] = now;
        if (next == recent.length) {
            next = 0;
            full = true;
        }
        Object key = source(peer);
        Failures previous = failures.remove(key);
        int count =
                previous == null || now - previous.last() >= EXPIRY ? 1 : Math.min(THRESHOLD + 5, previous.count() + 1);
        if (failures.size() == MAX_PEERS) failures.pollFirstEntry();
        failures.put(key, new Failures(count, now));
    }
}
