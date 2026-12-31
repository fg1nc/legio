package io.fginc.legio.jdbc;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.apache.calcite.avatica.AvaticaClientRuntimeException;
import org.apache.calcite.avatica.AvaticaSeverity;
import org.apache.calcite.avatica.ConnectionConfig;
import org.apache.calcite.avatica.remote.AvaticaHttpClient;
import org.apache.calcite.avatica.remote.AvaticaHttpClientFactory;
import org.apache.calcite.avatica.remote.KerberosConnection;

/**
 * The HTTP transport selected by {@link LegioDriver}. Public for Avatica's reflective factory loading.
 * The default Avatica transport retries POST on 503 and lost responses, including during a fetch.
 */
public final class LegioHttpClientFactory implements AvaticaHttpClientFactory {
    private static final int MAX_RESPONSE = 16 * 1024 * 1024;

    @Override
    public AvaticaHttpClient getClient(URL url, ConnectionConfig config, KerberosConnection kerberos) {
        String user = config.avaticaUser();
        String authorization = user == null
                ? null
                : "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        (user + ":" + config.avaticaPassword()).getBytes(StandardCharsets.UTF_8));
        return request -> {
            try {
                return post(url, authorization, request);
            } catch (IOException e) {
                throw new UncheckedIOException("Legio SQL transport failure", e);
            }
        };
    }

    private static byte[] post(URL url, String authorization, byte[] request) throws IOException {
        HttpURLConnection http = (HttpURLConnection) url.openConnection(Proxy.NO_PROXY);
        http.setConnectTimeout(10_000);
        http.setReadTimeout(180_000);
        http.setInstanceFollowRedirects(false);
        http.setUseCaches(false);
        http.setRequestMethod("POST");
        http.setDoOutput(true);
        // Fixed-length streaming prevents HttpURLConnection from buffering and replaying the POST.
        http.setFixedLengthStreamingMode(request.length);
        http.setRequestProperty("Content-Type", "application/octet-stream");
        if (authorization != null) {
            http.setRequestProperty("Authorization", authorization);
        }
        try {
            try (var out = http.getOutputStream()) {
                out.write(request);
            }
            int status = http.getResponseCode();
            if (status == 401 || status == 403) {
                throw new AvaticaClientRuntimeException(
                        "Legio access denied",
                        status,
                        status == 401 ? "28000" : "42501",
                        AvaticaSeverity.ERROR,
                        List.of(),
                        null);
            }
            // Avatica returns a serialized ErrorResponse on HTTP 500, with the original SQL state.
            if (status != 200 && status != 500) {
                throw new IOException("Unexpected HTTP status " + status);
            }
            long length = http.getContentLengthLong();
            try (InputStream input = status == 200 ? http.getInputStream() : http.getErrorStream()) {
                if (input == null || length > MAX_RESPONSE) {
                    throw new IOException("Missing or oversized response");
                }
                byte[] body = input.readNBytes(MAX_RESPONSE + 1);
                if (body.length > MAX_RESPONSE) {
                    throw new IOException("Oversized response");
                }
                if (body.length == 0 || (length >= 0 && body.length != length)) {
                    throw new IOException("Incomplete response");
                }
                return body;
            }
        } catch (RuntimeException | IOException e) {
            http.disconnect();
            throw e;
        }
    }
}
