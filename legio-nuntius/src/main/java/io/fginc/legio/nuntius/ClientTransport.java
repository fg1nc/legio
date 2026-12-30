package io.fginc.legio.nuntius;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;

/** Java 17 has no HttpClient.shutdownNow(). Own both pending requests and bodies delivered before EOF. */
final class ClientTransport {
    private volatile HttpClient http =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final Set<CompletableFuture<?>> pending = ConcurrentHashMap.newKeySet();
    private final Set<InputStream> bodies = ConcurrentHashMap.newKeySet();

    static Thread thread(Runnable task) {
        var thread = new Thread(task, "nuntius-events");
        thread.setDaemon(true);
        return thread;
    }

    /** Runs code of the application away from the threads of the HTTP client. */
    static void callback(Runnable task) {
        ForkJoinPool.commonPool().execute(task);
    }

    /** Without waiting. Fails with the exception of {@link #send}, possibly inside a CompletionException. */
    <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
        var client = http;
        if (client == null) return CompletableFuture.failedFuture(new IOException("Client closed"));
        var response = client.sendAsync(request, handler);
        pending.add(response);
        if (http == null) response.cancel(true);
        return response.handle((answer, failure) -> {
            pending.remove(response);
            if (failure == null) return answer;
            Throwable cause = AsyncRequests.cause(failure);
            throw new CompletionException(
                    cause instanceof CancellationException ? new IOException("Request cancelled", cause) : cause);
        });
    }

    <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler)
            throws IOException, InterruptedException {
        var client = http;
        if (client == null) throw new IOException("Client closed");
        var response = client.sendAsync(request, handler);
        pending.add(response);
        try {
            if (http == null) response.cancel(true);
            return response.get();
        } catch (InterruptedException interrupted) {
            response.cancel(true);
            throw interrupted;
        } catch (CancellationException cancelled) {
            throw new IOException("Request cancelled", cancelled);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof CancellationException cancelled)
                throw new IOException("Request cancelled", cancelled);
            if (failed.getCause() instanceof IOException io) throw io;
            if (failed.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IOException(failed.getCause());
        } finally {
            pending.remove(response);
        }
    }

    HttpResponse.BodyHandler<InputStream> stream() {
        return info -> HttpResponse.BodySubscribers.mapping(HttpResponse.BodySubscribers.ofInputStream(), body -> {
            bodies.add(body);
            if (http == null) discard(body);
            return new FilterInputStream(body) {
                @Override
                public void close() throws IOException {
                    bodies.remove(body);
                    super.close();
                }
            };
        });
    }

    void close() {
        http = null;
        pending.forEach(response -> response.cancel(true));
        bodies.forEach(this::discard);
    }

    private void discard(InputStream body) {
        bodies.remove(body);
        try {
            body.close();
        } catch (IOException ignored) {
            // Continue closing the other subscriptions and downloads.
        }
    }
}
