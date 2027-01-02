package io.fginc.legio.nuntius;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Only the anonymous readiness check can move to another server. */
final class ServerPool {
    private final List<URI> servers;
    private final Duration probeTimeout;
    private volatile int preferred;

    ServerPool(List<URI> servers, Duration probeTimeout) {
        this.probeTimeout = probeTimeout;
        this.servers = servers.stream().distinct().toList();
        if (this.servers.isEmpty()) throw new IllegalArgumentException("Expected at least one server");
        for (URI server : this.servers) {
            if (!("http".equalsIgnoreCase(server.getScheme()) || "https".equalsIgnoreCase(server.getScheme()))
                    || !server.getScheme().equalsIgnoreCase(this.servers.get(0).getScheme())
                    || server.getHost() == null
                    || server.getRawUserInfo() != null
                    || server.getPort() == 0
                    || server.getPort() > 65535
                    || !List.of("", "/").contains(server.getRawPath())
                    || server.getRawQuery() != null
                    || server.getRawFragment() != null)
                throw new IllegalArgumentException(
                        "Expected HTTP(S) origins with the same scheme and no credentials or path");
        }
    }

    static HttpRequest probe(URI server, Duration timeout) {
        return HttpRequest.newBuilder(server.resolve("/health/ready"))
                .header("Cache-Control", "no-cache")
                .timeout(timeout)
                .GET()
                .build();
    }

    /** A ready server that offers the capability, or any ready one when it is null. */
    URI select(ClientTransport http, String capability) throws InterruptedException {
        return select(http, capability, Set.of());
    }

    /** The same among the other servers. Null when some are excluded and no other one will do. */
    URI select(ClientTransport http, String capability, Set<URI> excluded) throws InterruptedException {
        var search = new Search(capability, excluded);
        for (URI server = search.next(); server != null; server = search.next()) {
            HttpResponse<Void> response;
            try {
                response = http.send(probe(server, probeTimeout), HttpResponse.BodyHandlers.discarding());
            } catch (IOException unavailable) {
                search.last = unavailable;
                continue;
            }
            if (search.accepts(response)) return server;
        }
        return search.none();
    }

    /** {@link #select(ClientTransport, String)} without waiting. */
    CompletableFuture<URI> selectAsync(ClientTransport http, String capability) {
        return probeNext(http, new Search(capability, Set.of()));
    }

    private CompletableFuture<URI> probeNext(ClientTransport http, Search search) {
        URI server = search.next();
        if (server == null) return CompletableFuture.completedFuture(search.none());
        return http.sendAsync(probe(server, probeTimeout), HttpResponse.BodyHandlers.discarding())
                .handle((response, failure) -> {
                    if (failure == null) return search.accepts(response);
                    if (!(AsyncRequests.cause(failure) instanceof IOException unavailable))
                        throw new CompletionException(AsyncRequests.cause(failure));
                    search.last = unavailable;
                    return false;
                })
                .thenCompose(
                        accepted -> accepted ? CompletableFuture.completedFuture(server) : probeNext(http, search));
    }

    /** One round over the servers, from the last one that did. */
    private final class Search {
        private final String capability;
        private final Set<URI> excluded;
        private final int start = preferred;
        private int tried;
        private boolean incompatible;
        private boolean lacking;
        /** Why the last server that did not answer as ready was left out. */
        IOException last;

        Search(String capability, Set<URI> excluded) {
            this.capability = capability;
            this.excluded = excluded;
        }

        /** The next server to probe, null after the last one. */
        URI next() {
            while (tried < servers.size()) {
                URI server = servers.get((start + tried++) % servers.size());
                if (!excluded.contains(server)) return server;
            }
            return null;
        }

        /** Whether the server just probed will do; the next operation starts from it then. */
        boolean accepts(HttpResponse<Void> response) {
            int status = response.statusCode();
            if (status == 401 || status == 403)
                throw new LegioException("Readiness check denied", new HttpStatusException(status, ""));
            if (status != 200) {
                last = new HttpStatusException(status, "Readiness check failed");
                return false;
            }
            if (!response.headers().allValues(ServiceWire.PROTOCOL_HEADER).equals(List.of(ServiceWire.PROTOCOL))) {
                incompatible = true;
                return false;
            }
            if (capability != null
                    && !ServiceWire.capabilities(response.headers().allValues(ServiceWire.CAPABILITIES_HEADER))
                            .contains(capability)) {
                lacking = true;
                return false;
            }
            preferred = (start + tried - 1) % servers.size();
            return true;
        }

        /** Null when some servers were excluded, else throws the reason. */
        URI none() {
            if (!excluded.isEmpty()) return null;
            if (lacking) throw new UnsupportedCapabilityException(capability, last);
            throw new LegioException(
                    incompatible
                            ? "Incompatible Nuntius protocol, expected " + ServiceWire.PROTOCOL
                            : "No ready Legio server",
                    last);
        }
    }
}
