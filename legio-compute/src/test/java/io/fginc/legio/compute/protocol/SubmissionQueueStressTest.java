package io.fginc.legio.compute.protocol;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.Mandatum;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// Several producers, random priorities, delays and cancellations. The checks do not depend on the
/// speed of the machine: a slow one only spaces the submissions further apart.
@Timeout(120)
class SubmissionQueueStressTest {
    private record Sent(int id, long at) {}

    private record Asked(int id, long enqueued, long delayNanos, CompletableFuture<Integer> future) {}

    /// The task carries its number: the fake executor reads it back.
    private record Numbered(int id) implements Mandatum<Integer> {
        @Override
        public Integer call(io.fginc.legio.TaskContext context) {
            return id;
        }
    }

    @Test
    void noWindowHoldsMoreThanTheLimitAndNothingIsLostOrEarly() throws Exception {
        for (int round = 0; round < 3; round++) {
            int limit = 3 + round;
            Duration window = Duration.ofMillis(30);
            List<Sent> sent = Collections.synchronizedList(new ArrayList<>());
            var failing = new AtomicInteger();
            ClusterExecutor executor = (ClusterExecutor) Proxy.newProxyInstance(
                    ClusterExecutor.class.getClassLoader(),
                    new Class<?>[] {ClusterExecutor.class},
                    (p, method, args) -> {
                        assertEquals("submit", method.getName());
                        int id = ((Numbered) args[0]).id();
                        sent.add(new Sent(id, System.nanoTime()));
                        if (id % 17 == 0) {
                            failing.incrementAndGet();
                            throw new RejectedExecutionException("worker refused");
                        }
                        return id % 5 == 0
                                ? CompletableFuture.supplyAsync(() -> id)
                                : CompletableFuture.completedFuture(id);
                    });
            List<Asked> asked = Collections.synchronizedList(new ArrayList<>());
            List<CompletableFuture<Integer>> cancelled = Collections.synchronizedList(new ArrayList<>());
            var ids = new AtomicInteger();
            try (var queue = new SubmissionQueue(executor, 10_000, limit, window);
                    var producers = Executors.newFixedThreadPool(4)) {
                var jobs = new ArrayList<java.util.concurrent.Future<?>>();
                for (int producer = 0; producer < 4; producer++) {
                    long seed = round * 10L + producer;
                    jobs.add(producers.submit(() -> {
                        var random = new SplittableRandom(seed);
                        for (int i = 0; i < 60; i++) {
                            int id = ids.incrementAndGet();
                            long delay = random.nextInt(3) == 0 ? random.nextLong(0, 40_000_000) : 0;
                            long before = System.nanoTime();
                            var future = queue.submit(new Numbered(id), random.nextInt(-5, 6), Duration.ofNanos(delay));
                            asked.add(new Asked(id, before, delay, future));
                            if (random.nextInt(6) == 0) {
                                future.cancel(false);
                                cancelled.add(future);
                            }
                            if (random.nextInt(4) == 0) Thread.sleep(random.nextInt(0, 3));
                        }
                        return null;
                    }));
                }
                for (var job : jobs) job.get();
                for (var ask : asked) {
                    try {
                        assertEquals(ask.id, ask.future.get(60, TimeUnit.SECONDS));
                    } catch (CancellationException expected) {
                        assertTrue(cancelled.contains(ask.future), "cancelled by the queue: " + ask.id);
                    } catch (ExecutionException refused) {
                        assertEquals(0, ask.id % 17, "failed: " + ask.id + " " + refused);
                        assertInstanceOf(RejectedExecutionException.class, refused.getCause());
                    }
                }
            }
            var times = new ArrayList<>(sent);
            times.sort(java.util.Comparator.comparingLong(Sent::at));
            for (int i = limit; i < times.size(); i++) {
                long span = times.get(i).at - times.get(i - limit).at;
                assertTrue(
                        span >= window.toNanos(),
                        (limit + 1) + " submissions in " + span + " ns, window " + window.toNanos() + ", limit "
                                + limit);
            }
            var sentIds = new java.util.HashSet<Integer>();
            for (var s : times) assertTrue(sentIds.add(s.id), "sent twice: " + s.id);
            for (var ask : asked) {
                if (!cancelled.contains(ask.future)) {
                    assertTrue(sentIds.contains(ask.id), "never sent: " + ask.id);
                }
            }
            for (var s : times) {
                var ask = asked.stream().filter(a -> a.id == s.id).findFirst().orElseThrow();
                assertTrue(s.at - ask.enqueued >= ask.delayNanos, "sent before its delay: " + s.id);
            }
        }
    }

    /// Even frequent cancellations neither hold capacity nor delay other tasks.
    @Test
    void manyCancelledEntriesNeitherFillTheQueueNorHoldBackTheOthers() throws Exception {
        ClusterExecutor executor = (ClusterExecutor) Proxy.newProxyInstance(
                ClusterExecutor.class.getClassLoader(),
                new Class<?>[] {ClusterExecutor.class},
                (p, method, args) -> CompletableFuture.completedFuture(((Numbered) args[0]).id()));
        try (var queue = new SubmissionQueue(executor, 3, 1000, Duration.ofSeconds(1))) {
            var kept = queue.submit(new Numbered(-1), 0, Duration.ofMillis(50));
            for (int i = 0; i < 20_000; i++) {
                boolean soon = i % 2 != 0;
                var task = queue.submit(new Numbered(i), i % 7, soon ? Duration.ofMillis(20) : Duration.ofHours(1));
                // A pause of this thread can let a task that is due soon start first: it then ends as usual.
                if (!task.cancel(false)) {
                    assertTrue(soon, "a task due in an hour was not cancelled");
                    assertEquals(i, task.get(10, TimeUnit.SECONDS));
                }
            }
            assertEquals(7, queue.submit(new Numbered(7), 0, Duration.ZERO).get(10, TimeUnit.SECONDS));
            assertEquals(-1, kept.get(10, TimeUnit.SECONDS));
        }
    }

    /// Priority 0 enqueued first, then an endless stream of priority 3: it must leave after a few selections.
    @Test
    void aBackgroundTaskLeavesAfterABoundedNumberOfUrgentOnes() throws Exception {
        var order = Collections.synchronizedList(new ArrayList<Integer>());
        var gate = new java.util.concurrent.Semaphore(0);
        ClusterExecutor executor = (ClusterExecutor) Proxy.newProxyInstance(
                ClusterExecutor.class.getClassLoader(), new Class<?>[] {ClusterExecutor.class}, (p, method, args) -> {
                    int id = ((Numbered) args[0]).id();
                    order.add(id);
                    gate.acquireUninterruptibly();
                    return CompletableFuture.completedFuture(id);
                });
        try (var queue = new SubmissionQueue(executor, 100, 1000, Duration.ofSeconds(1))) {
            queue.submit(new Numbered(1000), 0, Duration.ZERO); // occupies the dispatcher
            while (order.isEmpty()) Thread.sleep(1);
            var background = queue.submit(new Numbered(0), 0, Duration.ZERO);
            for (int i = 1; i <= 20; i++) {
                queue.submit(new Numbered(i), 3, Duration.ZERO);
                queue.submit(new Numbered(100 + i), 3, Duration.ZERO);
                gate.release();
                int size = i + 1;
                while (order.size() < size) Thread.sleep(1);
                if (order.contains(0)) break;
            }
            gate.release(100);
            assertEquals(0, background.get(10, TimeUnit.SECONDS));
            assertTrue(
                    order.indexOf(0) <= 10, "the background task left in position " + order.indexOf(0) + ": " + order);
        } finally {
            gate.release(1000);
        }
    }
}
