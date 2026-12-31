package io.fginc.legio.nuntius;

import io.fginc.legio.api.LegioMap;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Supplier;

/**
 * The asynchronous map operations of a client. {@link LegioMap#MAX_ASYNC} are accepted at once, {@link
 * #ON_NETWORK} of them are sent and the others wait their turn, in order: over HTTP/1.1 each one sent
 * takes a connection of the server. No thread waits for an answer. The futures given to the application
 * never complete on a thread of the HTTP client.
 */
final class AsyncRequests {
    static final int ON_NETWORK = 64;

    private final ArrayDeque<Call<?>> waiting = new ArrayDeque<>();
    private int accepted;
    private int sent;
    private boolean sending;

    private static final class Call<T> {
        final CompletableFuture<T> result = new CompletableFuture<>();
        final Supplier<CompletableFuture<T>> request;

        Call(Supplier<CompletableFuture<T>> request) {
            this.request = request;
        }
    }

    /**
     * The result of {@code request}, or its exception as it is. {@code request} runs once, on the caller's
     * thread or on one of the HTTP client: it must not wait. It does not run if the future is cancelled
     * before its turn.
     */
    <T> CompletableFuture<T> submit(Supplier<CompletableFuture<T>> request) {
        var call = new Call<>(request);
        synchronized (this) {
            if (accepted == LegioMap.MAX_ASYNC) {
                return CompletableFuture.failedFuture(new RejectedExecutionException(
                        "This client already has " + accepted + " asynchronous map operations in progress"));
            }
            accepted++;
            waiting.add(call);
        }
        call.result.whenComplete((value, failure) -> {
            if (call.result.isCancelled()) withdraw(call);
        });
        sendNext();
        return call.result;
    }

    private synchronized void withdraw(Call<?> cancelled) {
        if (waiting.remove(cancelled)) accepted--;
    }

    /** One thread at a time: a request that ends at once comes back here, and must not nest. */
    private void sendNext() {
        synchronized (this) {
            if (sending) return;
            sending = true;
        }
        while (true) {
            Call<?> next;
            synchronized (this) {
                next = sent < ON_NETWORK ? waiting.poll() : null;
                if (next == null) {
                    sending = false;
                    return;
                }
                sent++;
            }
            send(next);
        }
    }

    private <T> void send(Call<T> call) {
        CompletableFuture<T> answer;
        try {
            answer = call.request.get();
        } catch (RuntimeException | Error refused) {
            answer = CompletableFuture.failedFuture(refused);
        }
        answer.whenComplete((value, failure) -> {
            synchronized (this) {
                sent--;
                accepted--;
            }
            ClientTransport.callback(() -> {
                if (failure == null) call.result.complete(value);
                else call.result.completeExceptionally(cause(failure));
            });
            sendNext();
        });
    }

    static Throwable cause(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
    }
}
