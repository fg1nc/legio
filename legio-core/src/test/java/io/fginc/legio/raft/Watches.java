package io.fginc.legio.raft;

import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * The watches waiting on one state machine of a test, as a leader keeps them: asked again after
 * each applied command, answered empty when their wait ends. Not thread-safe: the owner calls it
 * under the lock that guards its state machine, and runs what {@link #ready} returns outside it.
 */
public final class Watches {

    private record Watch(byte[] query, CompletableFuture<byte[]> future) {}

    private final List<Watch> waiting = new ArrayList<>();

    /** Answers at once if the machine has an answer, else waits up to {@code wait}. */
    public CompletableFuture<byte[]> add(StateMachine machine, byte[] query, Duration wait, Object lock) {
        byte[] answer = machine.watch(query);
        if (answer != null) {
            return CompletableFuture.completedFuture(answer);
        }
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        waiting.add(new Watch(query, future));
        CompletableFuture.delayedExecutor(Math.max(0, wait.toMillis()), TimeUnit.MILLISECONDS)
                .execute(() -> {
                    synchronized (lock) {
                        waiting.removeIf(w -> w.future() == future);
                    }
                    future.complete(new byte[0]);
                });
        return future;
    }

    /** How many watches have no answer yet. */
    public int size() {
        return waiting.size();
    }

    /** The answers the machine has now, to complete once the lock is released. */
    public List<Runnable> ready(StateMachine machine) {
        List<Runnable> done = new ArrayList<>();
        Iterator<Watch> it = waiting.iterator();
        while (it.hasNext()) {
            Watch w = it.next();
            byte[] answer = machine.watch(w.query());
            if (answer != null) {
                it.remove();
                done.add(() -> w.future().complete(answer));
            }
        }
        return done;
    }
}
