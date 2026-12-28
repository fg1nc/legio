package io.fginc.legio.nuntius;

import io.fginc.legio.api.Services.Event;
import io.fginc.legio.api.Services.Feed;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.Set;
import java.util.concurrent.*;

/** One reader per subscription. The bounded handoff propagates backpressure to the SSE reader. */
final class RemoteFeed implements Feed {
    private final BlockingQueue<Event> events = new ArrayBlockingQueue<>(64);
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Thread reader;
    private volatile boolean closed;
    private volatile Exception failure;

    RemoteFeed(HttpClient http, HttpRequest.Builder request, Set<RemoteFeed> active) {
        reader = Thread.ofVirtual().unstarted(() -> {
            try {
                new EventStream(line -> events.put(ServiceWire.event(line)))
                        .follow(http, request, () -> closed, () -> ready.complete(null));
            } catch (Exception error) {
                failure = error;
                ready.completeExceptionally(error);
            } finally {
                active.remove(this);
            }
        });
    }

    Feed start() throws IOException, InterruptedException {
        reader.start();
        try {
            ready.get();
            return this;
        } catch (ExecutionException e) {
            throw failure();
        } catch (InterruptedException e) {
            close();
            throw e;
        }
    }

    private IOException failure() {
        return failure instanceof IOException io ? io : new IOException("Event stream failed", failure);
    }

    public Event poll() throws IOException, InterruptedException {
        if (closed) throw new IllegalStateException("Feed closed");
        if (events.isEmpty() && failure != null) throw failure();
        Event result = events.poll(250, TimeUnit.MILLISECONDS);
        if (closed) throw new IllegalStateException("Feed closed");
        if (result == null && failure != null && events.isEmpty()) throw failure();
        return result;
    }

    public void close() {
        closed = true;
        ready.completeExceptionally(new IOException("Feed closed"));
        reader.interrupt();
    }
}
