package io.fginc.legio.compute.protocol;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.Mandatum;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/// One bounded submission queue per application on the submitting node. Share the instance
/// across producers. Only calls through this queue share its sliding window. Worker-side
/// quotas still apply. The queue is in memory and does not survive a restart.
///
/// Submitting, selecting and cancelling cost O(log n) in the number of waiting tasks.
public final class SubmissionQueue implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(SubmissionQueue.class.getName());

    /// Highest score first, FIFO on ties. The score `priority + (selections - enqueued)` grows by
    /// one for every waiting entry at each selection, so `priority - enqueued` orders them the same
    /// way at any time and never needs updating.
    private static final Comparator<Entry<?>> BY_SCORE = Comparator.<Entry<?>>comparingLong(
                    entry -> entry.enqueued - entry.priority)
            .thenComparingLong(entry -> entry.sequence);

    private static final Comparator<Entry<?>> BY_DUE =
            Comparator.<Entry<?>>comparingLong(entry -> entry.due).thenComparingLong(entry -> entry.sequence);

    private final ClusterExecutor executor;
    private final int capacity;
    private final int limit;
    private final long window;
    /// Entries whose delay is over. Cancelled entries stay until they reach the top or a compaction.
    private final PriorityQueue<Entry<?>> ready = new PriorityQueue<>(BY_SCORE);
    /// Entries still in their delay, earliest due first.
    private final PriorityQueue<Entry<?>> delayed = new PriorityQueue<>(BY_DUE);
    private final ArrayDeque<Long> admissions = new ArrayDeque<>();
    /// Entries enqueued and neither selected nor completed: what the capacity counts.
    private int waiting;
    private long selections;
    private long sequence;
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
        if (waiting >= capacity) throw new RejectedExecutionException("Queue full");
        // Read on the enqueuing thread: inside a task, sub-tasks keep the quota of the first submitter.
        var deferred = executor instanceof DeferredSubmission member ? member : null;
        String payer = deferred == null ? null : deferred.payer();
        var settled = new CompletableFuture<T>();
        var result = deferred == null ? settled : deferred.follow(settled);
        var entry = new Entry<>(
                task, payer, priority, selections, sequence++, System.nanoTime() + delay.toNanos(), settled, result);
        (delay.isZero() ? ready : delayed).add(entry);
        waiting++;
        result.whenComplete((v, error) -> abandon(entry));
        if (!running) {
            running = true;
            Thread.ofVirtual().name("legio-submission").start(this::dispatch);
        } else {
            notifyAll();
        }
        return result;
    }

    /// Called whenever an entry's result completes. Takes the lock only while the entry still
    /// waits, so that the completion of a task already sent costs nothing here.
    private void abandon(Entry<?> entry) {
        if (!entry.waiting) return;
        synchronized (this) {
            if (!entry.waiting) return;
            entry.waiting = false;
            waiting--;
            // Cancelled entries leave the heaps lazily; compact them before they outnumber the others.
            if (ready.size() + delayed.size() > 2 * waiting + 64) {
                ready.removeIf(stale -> !stale.waiting);
                delayed.removeIf(stale -> !stale.waiting);
            }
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
        if (closed || waiting == 0) return;
        running = true;
        Thread.ofVirtual().name("legio-submission").start(this::dispatch);
    }

    private synchronized Entry<?> take() throws InterruptedException {
        for (; ; ) {
            if (waiting == 0) {
                ready.clear();
                delayed.clear();
                running = false;
                return null;
            }
            long now = System.nanoTime();
            while (!admissions.isEmpty() && now - admissions.getFirst() >= window) admissions.removeFirst();
            if (admissions.size() >= limit) {
                TimeUnit.NANOSECONDS.timedWait(this, window - (now - admissions.getFirst()));
                continue;
            }
            while (!delayed.isEmpty() && delayed.peek().due - now <= 0) {
                var due = delayed.poll();
                if (due.waiting) ready.add(due);
            }
            for (Entry<?> best; (best = ready.poll()) != null; ) {
                if (!best.waiting) continue;
                best.waiting = false;
                waiting--;
                // Completed while its callback waits for this lock: skip it as abandon() would.
                if (best.result.isDone()) continue;
                selections++;
                return best;
            }
            while (!delayed.isEmpty() && !delayed.peek().waiting) delayed.poll();
            if (delayed.isEmpty()) continue;
            TimeUnit.NANOSECONDS.timedWait(this, delayed.peek().due - now);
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
                    if (entry.waiting) {
                        entry.waiting = false;
                        abandoned.add(entry);
                    }
                }
                queue.clear();
            }
            waiting = 0;
            notifyAll();
        }
        for (var entry : abandoned) entry.result.cancel(false);
    }

    /// `settled` receives the outcome of the send; `result`, handed to the application, follows it.
    /// They are one future unless the executor is a [DeferredSubmission].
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
