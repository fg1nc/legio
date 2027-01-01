package io.fginc.legio.server;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import java.net.InetAddress;
import java.util.LinkedHashMap;
import java.util.concurrent.TimeUnit;

/** One backoff per direct peer across all protected contexts of one HTTP server. */
final class SignInLimit extends Authenticator {
    private static final int MAX_PEERS = 4096;
    private static final int THRESHOLD = 10;
    private static final long EXPIRY = TimeUnit.MINUTES.toNanos(1);

    private record Failures(int count, long last) {}

    private final LinkedHashMap<InetAddress, Failures> failures = new LinkedHashMap<>();
    private final Authenticator delegate;

    SignInLimit(Authenticator delegate) {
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
        failures.remove(peer);
    }

    synchronized long retryAfter(InetAddress peer, long now) {
        Failures previous = failures.get(peer);
        if (previous == null) return 0;
        long elapsed = now - previous.last();
        if (elapsed >= EXPIRY) {
            failures.remove(peer);
            return 0;
        }
        if (previous.count() < THRESHOLD) return 0;
        long delay = Math.min(30, 1L << (previous.count() - THRESHOLD));
        return Math.max(0, delay - TimeUnit.NANOSECONDS.toSeconds(elapsed));
    }

    synchronized void failed(InetAddress peer, long now) {
        Failures previous = failures.remove(peer);
        int count =
                previous == null || now - previous.last() >= EXPIRY ? 1 : Math.min(THRESHOLD + 5, previous.count() + 1);
        if (failures.size() == MAX_PEERS) failures.pollFirstEntry();
        failures.put(peer, new Failures(count, now));
    }
}
