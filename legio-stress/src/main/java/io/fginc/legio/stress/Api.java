package io.fginc.legio.stress;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * The HTTP API of {@code legio-server}, as an application outside the cluster calls it: one shared
 * client, HTTP/1.1, the operator token on every request, a bounded wait. A transport failure or a
 * timeout gives status 0, never an exception.
 */
final class Api implements AutoCloseable {
    /** A response, or status 0 when no response came. */
    record Reply(int status, String body, String consistency) {
        boolean answered() {
            return status != 0;
        }
    }

    private final HttpClient http;
    private final String token;
    private final Duration timeout;

    Api(String token, Duration timeout) {
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(3))
                .build();
        this.token = token;
        this.timeout = timeout;
    }

    private HttpRequest.Builder request(String url, String consistency) {
        var builder = HttpRequest.newBuilder(URI.create(url)).timeout(timeout);
        if (token != null) builder.header("Authorization", "Bearer " + token);
        if (consistency != null) builder.header("X-Legio-Consistency", consistency);
        return builder;
    }

    Reply send(String method, String url, byte[] body, String consistency) throws InterruptedException {
        var publisher =
                body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body);
        try {
            var response = http.send(
                    request(url, consistency).method(method, publisher).build(), HttpResponse.BodyHandlers.ofString());
            return reply(response);
        } catch (IOException e) {
            return new Reply(0, e.toString(), null);
        }
    }

    Reply get(String url) throws InterruptedException {
        return send("GET", url, null, null);
    }

    CompletableFuture<Reply> sendAsync(String method, String url, byte[] body) {
        var publisher =
                body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body);
        return http.sendAsync(
                        request(url, null).method(method, publisher).build(), HttpResponse.BodyHandlers.ofString())
                .thenApply(Api::reply)
                .exceptionally(e -> new Reply(0, e.toString(), null));
    }

    private static Reply reply(HttpResponse<String> response) {
        return new Reply(
                response.statusCode(),
                response.body(),
                response.headers().firstValue("X-Legio-Consistency").orElse(null));
    }

    @Override
    public void close() {
        http.close();
    }
}
