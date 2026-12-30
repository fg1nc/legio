package io.fginc.legio.nuntius;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapEvent;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapRegistration;
import io.fginc.legio.api.Services.Event;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * One listener of a map, a queue or a set: a thread reads its event stream and calls it, so a slow listener slows the stream
 * down until the server counts what it drops. The stream is opened again when it breaks, and the server
 * then announces a possible loss.
 */
final class RemoteListener implements MapRegistration {
    private static final System.Logger LOG = System.getLogger(RemoteListener.class.getName());

    private final MapListener<String, String> listener;
    private final Set<RemoteListener> active;
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Thread reader;
    private volatile boolean closed;

    RemoteListener(
            ClientTransport http,
            EventStream.Requests requests,
            MapListener<String, String> listener,
            Set<RemoteListener> active) {
        this.listener = listener;
        this.active = active;
        reader = ClientTransport.thread(() -> {
            try {
                new EventStream(this::receive).follow(http, requests, () -> closed, () -> ready.complete(null));
            } catch (InterruptedException stopped) {
                // closed
            } catch (IOException | RuntimeException failure) {
                if (!ready.completeExceptionally(failure) && !closed) end(failure);
            } finally {
                ready.completeExceptionally(new IOException("Listener closed"));
                active.remove(this);
            }
        });
    }

    /** Returns once the server registered the listener. */
    void start() throws IOException, InterruptedException {
        active.add(this);
        reader.start();
        try {
            ready.get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) throw io;
            if (e.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IOException(e.getCause());
        } catch (InterruptedException e) {
            close();
            throw e;
        }
    }

    private void receive(String line) throws InterruptedException {
        if (closed) throw new InterruptedException();
        Event event = ServiceWire.event(line);
        call(() -> {
            switch (event.kind()) {
                case ADDED, UPDATED, REMOVED, EXPIRED, EVICTED ->
                    listener.onEvent(new MapEvent<>(
                            MapEvent.Type.valueOf(event.kind().name()), event.key(), event.oldValue(), event.value()));
                default -> listener.onLost(event.partition(), event.count());
            }
        });
        if (closed) throw new InterruptedException();
    }

    private void end(Exception failure) {
        var cause = failure instanceof LegioException known
                ? known
                : new LegioException("The listener ended: " + failure.getMessage(), failure);
        LOG.log(System.Logger.Level.WARNING, "The server ended a listener", failure);
        call(() -> listener.onEnd(cause));
    }

    private static void call(Runnable callback) {
        try {
            callback.run();
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "A listener failed", failure);
        }
    }

    @Override
    public void close() {
        closed = true;
        active.remove(this);
        // From a callback, the reader stops by itself when the callback returns.
        if (Thread.currentThread() != reader) reader.interrupt();
    }
}
