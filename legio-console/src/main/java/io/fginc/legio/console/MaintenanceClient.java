package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.cli.LegioClient;
import io.fginc.legio.reports.LocalMaintenance;
import io.fginc.legio.reports.MaintenanceTrust;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/// Resolves maintenance rights from the console's local configuration, never from a member attribute.
final class MaintenanceClient {
    private final LegioNode legio;
    private final Path profile;
    private final boolean allowLocal;
    private final Map<String, String> env;

    MaintenanceClient(LegioNode legio, Path profile, boolean allowLocal, Map<String, String> env) {
        this.legio = legio;
        this.profile = profile;
        this.allowLocal = allowLocal;
        this.env = env;
    }

    String call(String member, long generation, String url, String action, String heap, boolean json)
            throws IOException, InterruptedException {
        if (action != null
                && !List.of("preview", "start", "resume", "stop", "restart").contains(action))
            throw new IOException("Unknown maintenance action");
        String key = action == null ? null : member + "@" + generation;
        if (env.containsKey("LEGIO_MAINTENANCE_SERVERS"))
            return LegioClient.maintenance(env, url, key, action, heap, json);
        if (url == null) throw new IOException("Ce membre ne publie aucune adresse d’administration.");
        var client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER)
                .proxy(HttpClient.Builder.NO_PROXY);
        var request = HttpRequest.newBuilder().timeout(Duration.ofSeconds(30));
        if (profile != null) {
            URI destination = URI.create(url);
            if (!"https".equals(destination.getScheme())
                    || destination.getHost() == null
                    || destination.getUserInfo() != null
                    || !"/".equals(destination.getRawPath())
                    || destination.getRawQuery() != null
                    || destination.getFragment() != null)
                throw new IOException("Adresse HTTPS du membre approuvé requise.");
            var trust = new MaintenanceTrust(profile, legio.localMember().uuid());
            client.sslContext(trust.client(member, destination));
            request.header("X-Legio-Maintenance", "1");
        } else {
            var token = allowLocal && LocalMaintenance.loopback(url)
                    ? LocalMaintenance.credential(legio.info().clusterName(), member, generation, url)
                    : null;
            if (token == null)
                throw new IOException(
                        "Accès local indisponible. Vérifiez le compte système et la version du serveur ou configurez LEGIO_MAINTENANCE_SERVERS et le jeton opérateur.");
            request.header("X-Legio-Local", token);
        }
        String query = "cluster/maintenance?format=" + (json ? "json" : "text");
        if (action != null) {
            query += "&key=" + URLEncoder.encode(key, StandardCharsets.UTF_8) + "&value=" + action;
            if (heap != null) query += "&heap=" + URLEncoder.encode(heap, StandardCharsets.UTF_8);
            if (!action.equals("preview")) request.PUT(HttpRequest.BodyPublishers.noBody());
        }
        request.uri(URI.create(url + query));
        try (var http = client.build()) {
            var response = http.send(
                    request.build(),
                    HttpResponse.BodyHandlers.limiting(
                            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8), 1024 * 1024));
            if (response.statusCode() == 403 || response.statusCode() == 401)
                throw new IOException(
                        "Maintenance refusée. Vérifiez les droits de la console et le profil d’administration.");
            if (response.statusCode() == 409) throw new IOException(response.body());
            if (response.statusCode() != 200)
                throw new IOException("Commande de maintenance refusée (HTTP " + response.statusCode() + ").");
            return response.body();
        }
    }
}
