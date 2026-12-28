package io.fginc.legio.internal.time;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;

class ThreadSchedulerTest {

    /**
     * Periodic tasks stuck on a lock (a partition held by a slow MapStore) must not stop the
     * others, such as the membership probe.
     */
    @Test
    void blockedPeriodicTasksDoNotStopTheOthers() throws Exception {
        ThreadScheduler scheduler = new ThreadScheduler();
        ReentrantLock partition = new ReentrantLock();
        partition.lock();
        try {
            CountDownLatch stuck = new CountDownLatch(4);
            for (int i = 0; i < 4; i++) {
                scheduler.repeat(Duration.ofMillis(10), () -> {
                    stuck.countDown();
                    partition.lock();
                    partition.unlock();
                });
            }
            CountDownLatch delayedStuck = new CountDownLatch(1);
            scheduler.schedule(Duration.ofMillis(5), () -> {
                delayedStuck.countDown();
                partition.lock();
                partition.unlock();
            });
            assertTrue(stuck.await(5, TimeUnit.SECONDS));
            assertTrue(delayedStuck.await(5, TimeUnit.SECONDS));

            AtomicInteger probes = new AtomicInteger();
            scheduler.repeat(Duration.ofMillis(10), probes::incrementAndGet);
            CountDownLatch once = new CountDownLatch(1);
            scheduler.schedule(Duration.ofMillis(10), once::countDown);
            assertTrue(once.await(5, TimeUnit.SECONDS), "a one-shot timer still fires");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (probes.get() < 5 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(probes.get() >= 5, "probe ran " + probes.get() + " times");
        } finally {
            partition.unlock();
            scheduler.close();
        }
    }

    @Test
    void aRepetitionNeverOverlapsItselfAndStopsOnCancel() throws Exception {
        ThreadScheduler scheduler = new ThreadScheduler();
        try {
            AtomicInteger running = new AtomicInteger();
            AtomicInteger overlaps = new AtomicInteger();
            AtomicInteger runs = new AtomicInteger();
            Scheduler.Cancellable repetition = scheduler.repeat(Duration.ofMillis(1), () -> {
                if (running.incrementAndGet() > 1) {
                    overlaps.incrementAndGet();
                }
                runs.incrementAndGet();
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                running.decrementAndGet();
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (runs.get() < 10 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            repetition.cancel();
            Thread.sleep(50);
            int after = runs.get();
            Thread.sleep(100);
            assertEquals(after, runs.get(), "no run after cancel");
            assertEquals(0, overlaps.get());
            assertTrue(after >= 10);
        } finally {
            scheduler.close();
        }
    }
}
