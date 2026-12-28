package io.fginc.legio.server;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;
import com.sun.net.httpserver.HttpsExchange;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.reports.LocalMaintenance;
import io.fginc.legio.reports.MaintenanceTrust;
import java.io.IOException;
import java.security.cert.X509Certificate;
import java.util.List;

/// Installed on the exact maintenance context only. A maintenance identity never grants map access.
final class MaintenanceAccess extends Authenticator implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(MaintenanceAccess.class.getName());
    private final Authenticator existing;
    private final LocalMaintenance local;
    private final MaintenanceTrust trust;

    private MaintenanceAccess(Authenticator existing, LocalMaintenance local, MaintenanceTrust trust) {
        this.existing = existing;
        this.local = local;
        this.trust = trust;
    }

    static MaintenanceAccess create(LegioNode node, LegioConfig config, HttpSecurity security, String url, int port) {
        if (config == null) return null;
        try {
            if (config.trustDirectory() != null && security.tls() != null) {
                var trust = new MaintenanceTrust(
                        config.trustDirectory(), node.localMember().uuid());
                return new MaintenanceAccess(security.authenticator(), null, trust);
            }
            if (security.authenticator() != null
                    || security.tls() != null
                    || config.insecure()
                    || config.nodeLinksAuthenticated()
                    || !config.persistIdentity()
                    || config.nodeId() != null
                    || !config.bindAddress().equals("127.0.0.1")
                    || !node.localMember().host().equals("127.0.0.1")
                    || !url.equals("http://127.0.0.1:" + port + "/")) return null;
            long generation = node.info().members().stream()
                    .filter(MemberInfo::local)
                    .findFirst()
                    .orElseThrow()
                    .generation();
            var local = LocalMaintenance.open(
                    config.clusterName(), node.localMember().uuid(), generation, url);
            return new MaintenanceAccess(null, local, null);
        } catch (IOException | IllegalArgumentException | UnsupportedOperationException ex) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    "Automatic maintenance disabled. Check private files or the member profile.");
            return null;
        }
    }

    private static final class Identity extends HttpPrincipal {
        Identity(String actor) {
            super(actor, "maintenance");
        }
    }

    static boolean authorized(HttpExchange ex) {
        return ex.getPrincipal() instanceof Identity || (ex.getPrincipal() != null && MapAccess.operator(ex));
    }

    @Override
    public Result authenticate(HttpExchange ex) {
        var headers = ex.getRequestHeaders();
        if (existing != null && headers.containsKey("Authorization")) return existing.authenticate(ex);
        if (!"/cluster/maintenance".equals(ex.getRequestURI().getRawPath())) return new Failure(404);
        if (headers.containsKey("Origin")
                || headers.containsKey("Sec-Fetch-Site")
                || headers.containsKey("Forwarded")
                || headers.keySet().stream().anyMatch(k -> k.regionMatches(true, 0, "X-Forwarded-", 0, 12))
                || headers.containsKey("X-Real-IP")) return new Failure(403);
        if (local != null
                && ex.getRemoteAddress().getAddress().isLoopbackAddress()
                && ex.getLocalAddress().getAddress().isLoopbackAddress()
                && headers.getOrDefault("X-Legio-Local", List.of()).size() == 1
                && local.accepts(headers.getFirst("X-Legio-Local"))) return new Success(new Identity("local-owner"));
        if (trust != null
                && ex instanceof HttpsExchange secure
                && "1".equals(headers.getFirst("X-Legio-Maintenance"))) {
            try {
                var certificate = (X509Certificate) secure.getSSLSession().getPeerCertificates()[0];
                return new Success(new Identity("trusted:" + trust.administrator(certificate)));
            } catch (IOException refused) {
                return new Failure(403);
            }
        }
        return existing == null ? new Failure(403) : existing.authenticate(ex);
    }

    @Override
    public void close() {
        if (local != null)
            try {
                local.close();
            } catch (IOException error) {
                LOG.log(System.Logger.Level.WARNING, "Could not remove the expired local maintenance credential");
            }
    }
}
