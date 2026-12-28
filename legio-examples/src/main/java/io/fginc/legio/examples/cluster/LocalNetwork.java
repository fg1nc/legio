package io.fginc.legio.examples.cluster;

import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Discovery;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import io.fginc.legio.spi.TransportFactory;
import java.io.IOException;
import java.net.ConnectException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * A network inside one JVM, written against Legio's public transport and discovery interfaces
 * ({@link io.fginc.legio.spi}): each node listens on {@code <host>:5701}, and the demo can cut every
 * link between two groups of hosts, then heal them. Real Legio nodes run on it unchanged.
 */
final class LocalNetwork {

    static final int PORT = 5701;

    private final Map<Address, RequestHandler> listening = new ConcurrentHashMap<>();
    private final Set<Set<String>> cut = ConcurrentHashMap.newKeySet();

    /** The transport of the node on {@code host}. */
    TransportFactory transport(String host) {
        return settings -> new Transport() {
            private final Address self = new Address(host, PORT);

            @Override
            public int port() {
                return PORT;
            }

            @Override
            public void start(RequestHandler handler) {
                listening.put(self, handler);
            }

            @Override
            public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
                RequestHandler handler = listening.get(to);
                if (handler == null || isCut(host, to.host())) {
                    return CompletableFuture.failedFuture(new ConnectException("no route to " + to));
                }
                CompletableFuture<byte[]> response = new CompletableFuture<>();
                Thread.ofVirtual().start(() -> {
                    byte[] answer = handler.handle(payload);
                    if (isCut(host, to.host())) {
                        response.completeExceptionally(new IOException("link to " + to + " cut"));
                    } else {
                        response.complete(answer);
                    }
                });
                return response.orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
            }

            @Override
            public void close() {
                listening.remove(self, listening.get(self));
            }
        };
    }

    /** Finds every node listening on this network. */
    Discovery discovery() {
        return () -> List.copyOf(listening.keySet());
    }

    /** Cuts every link between a host of {@code side} and a host of {@code other}. */
    void split(List<String> side, List<String> other) {
        for (String a : side) {
            for (String b : other) {
                cut.add(Set.of(a, b));
            }
        }
    }

    /** Restores every link. */
    void heal() {
        cut.clear();
    }

    private boolean isCut(String a, String b) {
        return !a.equals(b) && cut.contains(Set.of(a, b));
    }
}
