package io.fginc.legio.compute.protocol;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.Mandatum;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/// One bounded submission queue per application on the submitting node. Share the instance
/// across producers. Only calls through this queue share its sliding window. Worker-side
/// quotas still apply. The queue is in memory and does not survive a restart.
public final class SubmissionQueue implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(SubmissionQueue.class.getName());
    private final ClusterExecutor executor;
    private final int capacity;
    private final int limit;
    private final long window;
    private final List<Entry<?>> pending = new ArrayList<>();
    private final ArrayDeque<Long> admissions = new ArrayDeque<>();
    private long selections;
    private boolean running;
    private boolean closed;

    /// At most limit submissions per window. Capacity counts waiting tasks, including delayed ones.
    public SubmissionQueue(ClusterExecutor executor, int capacity, int limit, Duration window) {
        this.executor = Objects.requireNonNull(executor, "executor");
        if (capacity < 1 || limit < 1 || !window.isPositive()) {
            throw new IllegalArgumentException("Expected positive capacity, limit and window");
        }
        this.capacity = capacity;
        this.limit = limit;
        this.window = window.toNanos();
    }

    /// Enqueues a task without reserving a worker. Higher priorities go first among eligible
    /// tasks, FIFO on ties. Waiting entries gain one priority point per selection, even during a delay.
    /// A full or closed queue throws RejectedExecutionException.
    /// Cancellation before selection prevents submission. After selection it is best effort.
    /// With a member's executor, the task counts for whoever pays for the calling thread, as with
    /// [ClusterExecutor#submit], and a task waiting for the returned future with `get` or `join`
    /// gives its slot back meanwhile.
    public synchronized <T> CompletableFuture<T> submit(Mandatum<T> task, int priority, Duration delay) {
        Objects.requireNonNull(task, "task");
        if (delay.isNegative()) throw new IllegalArgumentException("Negative delay");
        if (closed) throw new RejectedExecutionException("Queue closed");
        pending.removeIf(entry -> entry.result.isDone());
        if (pending.size() >= capacity) throw new RejectedExecutionException("Queue full");
        // Read on the enqueuing thread: inside a task, sub-tasks keep the quota of the first submitter.
        var deferred = executor instanceof DeferredSubmission member ? member : null;
        String payer = deferred == null ? null : deferred.payer();
        var settled = new CompletableFuture<T>();
        var result = deferred == null ? settled : deferred.follow(settled);
        pending.add(
                new Entry<>(task, payer, priority, selections, System.nanoTime() + delay.toNanos(), settled, result));
        result.whenComplete((v, error) -> {
            synchronized (this) {
                notifyAll();
            }
        });
        if (!running) {
            running = true;
            Thread.ofVirtual().name("legio-submission").start(this::dispatch);
        } else {
            notifyAll();
        }
        return result;
    }

    private void dispatch() {
        boolean idle = false;
        try {
            for (; ; ) {
                var entry = take();
                if (entry == null) {
                    idle = true;
                    return;
                }
                entry.send(executor);
                // Only this dispatcher uses admissions. Count even rejected attempts.
                admissions.addLast(System.nanoTime());
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            idle = true;
            close();
        } finally {
            if (!idle) replaceDispatcher();
        }
    }

    /// The dispatcher stopped on an unexpected throwable: start another one so that waiting
    /// tasks still go out, and so that `running` never stays true without a dispatcher.
    private synchronized void replaceDispatcher() {
        LOG.log(System.Logger.Level.ERROR, "Submission dispatcher stopped unexpectedly, starting a new one");
        running = false;
        if (closed || pending.isEmpty()) return;
        running = true;
        Thread.ofVirtual().name("legio-submission").start(this::dispatch);
    }

    private synchronized Entry<?> take() throws InterruptedException {
        for (; ; ) {
            pending.removeIf(entry -> entry.result.isDone());
            if (pending.isEmpty()) {
                running = false;
                return null;
            }
            long now = System.nanoTime();
            while (!admissions.isEmpty() && now - admissions.getFirst() >= window) admissions.removeFirst();
            if (admissions.size() >= limit) {
                TimeUnit.NANOSECONDS.timedWait(this, window - (now - admissions.getFirst()));
                continue;
            }
            long wait = Long.MAX_VALUE;
            Entry<?> best = null;
            for (var entry : pending) {
                long delay = entry.due - now;
                if (delay > 0) wait = Math.min(wait, delay);
                else if (best == null || entry.score(selections) > best.score(selections)) best = entry;
            }
            if (best != null) {
                selections++;
                pending.remove(best);
                return best;
            }
            TimeUnit.NANOSECONDS.timedWait(this, wait);
        }
    }

    /// Cancels pending entries. Already selected tasks keep their normal completion semantics.
    @Override
    public void close() {
        List<Entry<?>> abandoned;
        synchronized (this) {
            closed = true;
            abandoned = List.copyOf(pending);
            pending.clear();
            notifyAll();
        }
        for (var entry : abandoned) entry.result.cancel(false);
    }

    /// `settled` receives the outcome of the send; `result`, handed to the application, follows it.
    /// They are one future unless the executor is a [DeferredSubmission].
    private record Entry<T>(
            Mandatum<T> task,
            String payer,
            int priority,
            long enqueued,
            long due,
            CompletableFuture<T> settled,
            CompletableFuture<T> result) {
        long score(long selections) {
            return priority + (selections - enqueued);
        }

        void send(ClusterExecutor executor) {
            if (result.isDone()) return;
            try {
                var sent = payer == null ? executor.submit(task) : ((DeferredSubmission) executor).submit(task, payer);
                result.whenComplete((v, error) -> {
                    if (!sent.isDone()) sent.cancel(true);
                });
                // Do not run client continuations on the dispatcher when submit returns a completed future.
                sent.whenCompleteAsync(
                        (value, error) -> {
                            if (error == null) settled.complete(value);
                            else settled.completeExceptionally(error);
                        },
                        Thread::startVirtualThread);
            } catch (Throwable failure) {
                // An Error too, such as StackOverflowError on a task nested too deep to serialize:
                // it fails this task only, and the dispatcher goes on with the next one.
                try {
                    Thread.startVirtualThread(() -> settled.completeExceptionally(failure));
                } catch (Throwable noThread) {
                    settled.completeExceptionally(failure);
                }
            }
        }
    }
}
