package io.fginc.legio.compute.protocol;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.Mandatum;
import io.fginc.legio.compute.SubmissionFuture;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/// One bounded submission queue per application on the submitting node. Share the instance
/// across producers. Only calls through this queue share its sliding window. Worker-side
/// quotas still apply. The queue is in memory and does not survive a restart.
///
/// With a member's executor, queue operations cost O(log n) per task. Selecting can also
/// move several newly eligible tasks at once from the delayed set to the ready set. A custom
/// [DeferredSubmission] can require a scan for completed futures when the queue is full.
public final class SubmissionQueue implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(SubmissionQueue.class.getName());

    /// Highest score first, FIFO on ties. The score `priority + (selections - enqueued)` grows by
    /// one for every waiting entry at each selection, so `priority - enqueued` orders them the same
    /// way at any time and never needs updating.
    private static final Comparator<Entry<?>> BY_SCORE = Comparator.<Entry<?>>comparingLong(
                    entry -> entry.enqueued - entry.priority)
            .thenComparingLong(entry -> entry.sequence);

    // Elapsed time since construction plus a delay can exceed Long.MAX_VALUE. Order these
    // offsets as unsigned, while the remaining wait (due - elapsed) always fits a signed long.
    private static final Comparator<Entry<?>> BY_DUE = (left, right) -> {
        int order = Long.compareUnsigned(left.due, right.due);
        return order != 0 ? order : Long.compare(left.sequence, right.sequence);
    };
    private final long origin = System.nanoTime();

    private final ClusterExecutor executor;
    private final int capacity;
    private final int limit;
    private final long window;
    /// Ordered sets let cancellation release even a far-future task and its payload immediately.
    private final TreeSet<Entry<?>> ready = new TreeSet<>(BY_SCORE);
    private final TreeSet<Entry<?>> delayed = new TreeSet<>(BY_DUE);
    private final ArrayDeque<Long> admissions = new ArrayDeque<>();
    private long selections;
    private long sequence;
    private boolean customFutures;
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
        if (waiting() >= capacity && !(customFutures && (releaseCompleted(ready) || releaseCompleted(delayed)))) {
            throw new RejectedExecutionException("Queue full");
        }
        // Read on the enqueuing thread: inside a task, sub-tasks keep the quota of the first submitter.
        var deferred = executor instanceof DeferredSubmission member ? member : null;
        String payer = deferred == null ? null : deferred.payer();
        var submission = SubmissionFuture.<T>create(executor);
        var settled = submission == null ? new CompletableFuture<T>() : submission;
        var result = submission == null ? deferred.follow(settled) : submission;
        var entry = new Entry<>(
                task,
                payer,
                priority,
                selections,
                sequence++,
                System.nanoTime() - origin + delay.toNanos(),
                settled,
                result);
        (delay.isZero() ? ready : delayed).add(entry);
        if (submission != null) submission.releaseOnCompletion(() -> abandon(entry));
        else {
            customFutures = true;
            result.whenComplete((v, error) -> abandon(entry));
        }
        if (!running) {
            running = true;
            Thread.ofVirtual().name("legio-submission").start(this::dispatch);
        } else {
            notifyAll();
        }
        return result;
    }

    synchronized int waiting() {
        return ready.size() + delayed.size();
    }

    // Only custom DeferredSubmission implementations can supply a future whose callback runs
    // before abandon(). In that case recover one completed slot before rejecting a replacement.
    private boolean releaseCompleted(TreeSet<Entry<?>> entries) {
        for (var entry : entries) {
            if (entry.result.isDone()) {
                abandon(entry);
                return true;
            }
        }
        return false;
    }

    /// Called whenever an entry's result completes. Takes the lock only while the entry still
    /// waits, so that the completion of a task already sent costs nothing here.
    private void abandon(Entry<?> entry) {
        if (!entry.waiting) return;
        synchronized (this) {
            if (!entry.waiting) return;
            entry.waiting = false;
            if (!ready.remove(entry)) delayed.remove(entry);
            // The dispatcher may be sleeping for this entry's delay: let it see that it is gone.
            notifyAll();
        }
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
        if (closed || (ready.isEmpty() && delayed.isEmpty())) return;
        running = true;
        Thread.ofVirtual().name("legio-submission").start(this::dispatch);
    }

    private synchronized Entry<?> take() throws InterruptedException {
        for (; ; ) {
            if (ready.isEmpty() && delayed.isEmpty()) {
                running = false;
                return null;
            }
            long now = System.nanoTime();
            while (!admissions.isEmpty() && now - admissions.getFirst() >= window) admissions.removeFirst();
            if (admissions.size() >= limit) {
                TimeUnit.NANOSECONDS.timedWait(this, window - (now - admissions.getFirst()));
                continue;
            }
            long elapsed = now - origin;
            while (!delayed.isEmpty() && delayed.first().due - elapsed <= 0) {
                ready.add(delayed.pollFirst());
            }
            for (Entry<?> best; (best = ready.pollFirst()) != null; ) {
                best.waiting = false;
                // Completed while its callback waits for this lock: skip it as abandon() would.
                if (best.result.isDone()) continue;
                selections++;
                return best;
            }
            if (delayed.isEmpty()) continue;
            TimeUnit.NANOSECONDS.timedWait(this, delayed.first().due - elapsed);
        }
    }

    /// Cancels pending entries. Already selected tasks keep their normal completion semantics.
    @Override
    public void close() {
        List<Entry<?>> abandoned = new ArrayList<>();
        synchronized (this) {
            closed = true;
            for (var queue : List.of(ready, delayed)) {
                for (var entry : queue) {
                    entry.waiting = false;
                    abandoned.add(entry);
                }
                queue.clear();
            }
            notifyAll();
        }
        for (var entry : abandoned) entry.result.cancel(false);
    }

    /// `settled` receives the outcome of the send; `result`, handed to the application, follows it.
    /// Only a custom [DeferredSubmission] needs a separate future.
    private static final class Entry<T> {
        final Mandatum<T> task;
        final String payer;
        final int priority;
        final long enqueued;
        final long sequence;
        final long due;
        final CompletableFuture<T> settled;
        final CompletableFuture<T> result;
        /// True from enqueueing until selection or completion. Written under the queue's lock.
        volatile boolean waiting = true;

        Entry(
                Mandatum<T> task,
                String payer,
                int priority,
                long enqueued,
                long sequence,
                long due,
                CompletableFuture<T> settled,
                CompletableFuture<T> result) {
            this.task = task;
            this.payer = payer;
            this.priority = priority;
            this.enqueued = enqueued;
            this.sequence = sequence;
            this.due = due;
            this.settled = settled;
            this.result = result;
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
