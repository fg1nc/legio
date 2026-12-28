package io.fginc.legio;

import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import io.fginc.legio.spi.TransportFactory;
import java.io.IOException;
import java.net.ConnectException;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Cuts links between real nodes, as an unplugged cable would: a {@link TransportFactory} that
 * decorates the TCP transport and refuses requests over a cut link. Plug the same instance into
 * every node of a test with {@link LegioConfig.Builder#transportFactory}, then {@link #cut} and
 * {@link #heal}. A request already sent when the link is cut still gets its answer.
 *
 * <p>Links are identified by the local port of the sending transport and the address it sends to,
 * so every node of the test must listen on its own port.
 */
public final class LinkCutter implements TransportFactory {

    private record Link(int fromPort, Address to) {}

    private final Set<Link> cut = ConcurrentHashMap.newKeySet();

    /** Both directions between {@code a} and {@code b} refuse new requests. */
    public void cut(Member a, Member b) {
        cut.add(new Link(a.port(), b.address()));
        cut.add(new Link(b.port(), a.address()));
    }

    /** Restores every cut link. */
    public void heal() {
        cut.clear();
    }

    @Override
    public Transport open(Settings settings) throws IOException {
        return new Cuttable(TcpTransport.FACTORY.open(settings));
    }

    private final class Cuttable implements Transport {
        private final Transport transport;

        Cuttable(Transport transport) {
            this.transport = transport;
        }

        @Override
        public int port() {
            return transport.port();
        }

        @Override
        public void start(RequestHandler handler) {
            transport.start(handler);
        }

        @Override
        public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
            if (cut.contains(new Link(port(), to))) {
                return CompletableFuture.failedFuture(new ConnectException("link to " + to + " is cut"));
            }
            return transport.request(to, payload, timeout);
        }

        @Override
        public void close() {
            transport.close();
        }
    }
}
