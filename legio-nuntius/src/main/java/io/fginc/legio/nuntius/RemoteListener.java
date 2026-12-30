package io.fginc.legio.nuntius;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.Services.Event;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;

/**
 * One listener: a thread reads its event stream and calls it, so a slow listener slows the stream down until
 * the server counts what it drops or overwrites. A stream that breaks is opened again, after the last event
 * handed over when its events have a cursor.
 */
final class RemoteListener implements Registration {
    private static final System.Logger LOG = System.getLogger(RemoteListener.class.getName());

    private final Consumer<Event> receiver;
    private final Consumer<LegioException> onEnd;
    private final Set<RemoteListener> active;
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Thread reader;
    private volatile boolean closed;
    private boolean calling;

    /**
     * @param receiver reads each event and calls the listener
     * @param onEnd    told why the stream ended for good
     */
    RemoteListener(
            ClientTransport http,
            EventStream.Requests requests,
            Consumer<Event> receiver,
            Consumer<LegioException> onEnd,
            Set<RemoteListener> active) {
        this.receiver = receiver;
        this.onEnd = onEnd;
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
        call(() -> receiver.accept(event));
        if (closed) throw new InterruptedException();
    }

    private void end(Exception failure) {
        var cause = failure instanceof LegioException known
                ? known
                : new LegioException("The listener ended: " + failure.getMessage(), failure);
        LOG.log(System.Logger.Level.WARNING, "The server ended a listener", failure);
        call(() -> onEnd.accept(cause));
    }

    private void call(Runnable callback) {
        synchronized (this) {
            if (closed) return;
            calling = true;
        }
        try {
            callback.run();
        } catch (RuntimeException | Error failure) {
            LOG.log(System.Logger.Level.WARNING, "A listener failed", failure);
        } finally {
            synchronized (this) {
                calling = false;
            }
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
