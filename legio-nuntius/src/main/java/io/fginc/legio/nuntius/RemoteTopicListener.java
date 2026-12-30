package io.fginc.legio.nuntius;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Services.Event;
import io.fginc.legio.api.Services.Kind;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.api.TopicRegistration;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * One topic listener: a thread reads its event stream and calls it, so a slow listener slows the stream
 * down until the server counts what was overwritten. A stream that breaks is opened again after the last
 * message handed over.
 */
final class RemoteTopicListener implements TopicRegistration {
    private static final System.Logger LOG = System.getLogger(RemoteTopicListener.class.getName());

    private final TopicListener<String> listener;
    private final Set<RemoteTopicListener> active;
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Thread reader;
    private volatile boolean closed;
    private boolean calling;

    RemoteTopicListener(
            ClientTransport http,
            EventStream.Requests requests,
            TopicListener<String> listener,
            Set<RemoteTopicListener> active) {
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

    /** Returns once the server answered with the stream. */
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
        Event event = ServiceWire.event(line);
        synchronized (this) {
            if (closed) throw new InterruptedException();
            calling = true;
        }
        try {
            call(() -> {
                if (event.kind() == Kind.MESSAGE)
                    listener.onMessage(new TopicMessage<>(event.cursor() - 1, event.value()));
                else listener.onLost(event.cursor(), event.count());
            });
        } finally {
            synchronized (this) {
                calling = false;
            }
        }
        if (closed) throw new InterruptedException();
    }

    private void end(Exception failure) {
        var cause = failure instanceof LegioException known
                ? known
                : new LegioException("The topic listener ended: " + failure.getMessage(), failure);
        LOG.log(System.Logger.Level.WARNING, "The server ended a topic listener", failure);
        call(() -> listener.onEnd(cause));
    }

    private static void call(Runnable callback) {
        try {
            callback.run();
        } catch (RuntimeException | Error failure) {
            LOG.log(System.Logger.Level.WARNING, "A topic listener failed", failure);
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        active.remove(this);
        // The reader stops by itself after a callback in progress, which must not be interrupted.
        if (!calling) reader.interrupt();
    }
}
