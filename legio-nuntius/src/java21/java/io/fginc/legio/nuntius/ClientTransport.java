package io.fginc.legio.nuntius;

import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/** Java 21+ handles cancellation of pending requests and open bodies in the JDK. */
final class ClientTransport {
    private final HttpClient http =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    static Thread thread(Runnable task) {
        return Thread.ofVirtual().unstarted(task);
    }

    /** Runs code of the application away from the threads of the HTTP client. */
    static void callback(Runnable task) {
        Thread.startVirtualThread(task);
    }

    /** Without waiting. Fails with the exception of {@link #send}, possibly inside a CompletionException. */
    <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
        return http.sendAsync(request, handler);
    }

    <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler)
            throws IOException, InterruptedException {
        return http.send(request, handler);
    }

    HttpResponse.BodyHandler<InputStream> stream() {
        return HttpResponse.BodyHandlers.ofInputStream();
    }

    void close() {
        http.shutdownNow();
    }
}
