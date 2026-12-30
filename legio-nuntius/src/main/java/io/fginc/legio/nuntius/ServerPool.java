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

/** Only the anonymous readiness check can move to another server. */
final class ServerPool {
    private final List<URI> servers;
    private volatile int preferred;

    ServerPool(List<URI> servers) {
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
        int start = preferred;
        IOException last = null;
        boolean incompatible = false;
        boolean lacking = false;
        for (int i = 0; i < servers.size(); i++) {
            int index = (start + i) % servers.size();
            URI server = servers.get(index);
            if (excluded.contains(server)) continue;
            HttpResponse<Void> response;
            try {
                response = http.send(probe(server, Duration.ofSeconds(2)), HttpResponse.BodyHandlers.discarding());
            } catch (IOException unavailable) {
                last = unavailable;
                continue;
            }
            int status = response.statusCode();
            if (status == 401 || status == 403)
                throw new LegioException("Readiness check denied", new HttpStatusException(status, ""));
            if (status != 200) {
                last = new HttpStatusException(status, "Readiness check failed");
                continue;
            }
            if (!response.headers().allValues(ServiceWire.PROTOCOL_HEADER).equals(List.of(ServiceWire.PROTOCOL))) {
                incompatible = true;
                continue;
            }
            if (capability != null
                    && !ServiceWire.capabilities(response.headers().allValues(ServiceWire.CAPABILITIES_HEADER))
                            .contains(capability)) {
                lacking = true;
                continue;
            }
            preferred = index;
            return server;
        }
        if (!excluded.isEmpty()) return null;
        if (lacking) throw new UnsupportedCapabilityException(capability, last);
        throw new LegioException(
                incompatible
                        ? "Incompatible Nuntius protocol, expected " + ServiceWire.PROTOCOL
                        : "No ready Legio server",
                last);
    }
}
