package io.fginc.legio.cli;

import static io.fginc.legio.cli.TrustFiles.*;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import javax.net.ssl.SSLContext;

/// Read-only view for one explicitly authorized member. Neither authority files nor
/// administrator credentials are needed. The endpoint and TLS pin come from the local profile.
public final class TrustObserver {
    private static final Set<String> DECISIONS =
            Set.of("APPROVED", "REVOKED", "QUARANTINED", "PENDING", "INVITED", "EXPIRED");
    private final SSLContext context;
    private final String endpoint;
    private final HttpRequest request;

    /// @param id stable member name
    /// @param decision registry decision, independent of SWIM and certificate validity
    /// @param expiresAt certificate expiry in epoch milliseconds, or zero if none was issued
    public record Identity(String id, String decision, long expiresAt) {}

    /// @param folder private member profile already used to join this cluster
    /// @param member expected identity of the local member
    /// @throws IOException if this profile cannot be read
    public TrustObserver(Path folder, String member) throws IOException {
        var profile = load(folder.resolve("node.properties"));
        var uri = URI.create(profile.getProperty("authority"));
        endpoint = "https://" + host(uri.getHost()) + ":" + uri.getPort();
        var lease = profile.getProperty("lease", "");
        if (!endpoint.equals(uri.toString())
                || uri.getPort() < 1
                || uri.getPort() > 65535
                || !member.equals(profile.getProperty("id"))
                || !lease.matches("[a-f0-9]{64}")) throw new IOException("Invalid trust observer profile");
        context = pinned(blob(folder.resolve("authority.der")));
        request = HttpRequest.newBuilder(uri.resolve("/v1/observations"))
                .timeout(Duration.ofSeconds(3))
                .header("Authorization", "Bearer " + lease)
                .GET()
                .build();
    }

    /// @return HTTPS origin of the pinned registry
    public String source() {
        return endpoint;
    }

    /// Reads a bounded report without changing lease freshness or registry decisions.
    /// @return current decisions or null if the member has no read permission
    /// @throws IOException when the authority cannot supply a valid report
    /// @throws InterruptedException when the read is interrupted
    public List<Identity> snapshot() throws IOException, InterruptedException {
        try (var client = HttpClient.newBuilder()
                .sslContext(context)
                .proxy(HttpClient.Builder.NO_PROXY)
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofSeconds(2))
                .build()) {
            var response = client.send(
                    request, BodyHandlers.limiting(BodyHandlers.ofString(StandardCharsets.US_ASCII), 1024 * 100));
            if (response.statusCode() == 403) return null;
            if (response.statusCode() != 200) throw new IOException("Trust authority unavailable");
            var list = new ArrayList<Identity>();
            for (String line : response.body().lines().toList()) {
                var fields = line.split("\t", -1);
                if (fields.length != 3 || !DECISIONS.contains(fields[1])) throw new IOException("Invalid trust report");
                long expiry = Long.parseLong(fields[2]);
                if (expiry < 0 || expiry > 253402300799999L) throw new IOException("Invalid certificate date");
                list.add(new Identity(id(fields[0]), fields[1], expiry));
            }
            if (list.isEmpty()) throw new IOException("Empty trust report");
            return List.copyOf(list);
        } catch (IllegalArgumentException ex) {
            throw new IOException("Invalid trust report");
        }
    }
}
