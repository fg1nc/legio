package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.ServiceScheduler;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class SnapshotWriterTest {

    private static final int CHUNK = SnapshotWriter.CHUNK;
    private static final int MOST = 20;

    private final ConcurrentMap<Integer, byte[]> stored = new ConcurrentHashMap<>();

    @Test
    void aSnapshotOfAnySizeIsReadBackFromItsPieces() throws Exception {
        for (int size : List.of(0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 5 * CHUNK, 5 * CHUNK + 7)) {
            stored.clear();
            Random random = new Random(size);
            byte[] state = new byte[size];
            random.nextBytes(state);
            SnapshotWriter writer = new SnapshotWriter(new Threads(), stored::put, () -> true);
            for (int at = 0; at < size; ) {
                int n = Math.min(size - at, random.nextInt(random.nextBoolean() ? 9 : CHUNK * 2));
                if (n == 1) {
                    writer.write(state[at]);
                } else {
                    writer.write(state, at, n);
                }
                at += n;
            }
            int pieces = writer.acknowledge().get();
            assertEquals(Math.max(1, Math.ceilDiv(size, CHUNK)), pieces);
            assertEquals(pieces, stored.size());
            assertArrayEquals(state, new SnapshotReader(stored::get).readAllBytes());
            SnapshotReader single = new SnapshotReader(stored::get);
            for (int i = 0; i < Math.min(size, 10); i++) {
                assertEquals(state[i] & 0xff, single.read());
            }
        }
    }

    /** Three gigabytes go through with a few pieces in memory, and come back. */
    @Test
    void aSnapshotMayBeLargerThanAnArray() throws Exception {
        long size = 3L << 30;
        AtomicLong bytes = new AtomicLong();
        AtomicInteger last = new AtomicInteger(-1);
        SnapshotWriter writer = new SnapshotWriter(
                new Threads(),
                (index, piece) -> {
                    bytes.addAndGet(piece.length - 1);
                    if (SnapshotReader.last(piece)) {
                        last.set(index);
                    }
                },
                () -> true,
                MOST);
        byte[] block = new byte[1 << 20];
        for (long written = 0; written < size; written += block.length) {
            writer.write(block);
        }
        int pieces = writer.acknowledge().get();
        assertEquals(size, bytes.get());
        assertEquals(pieces - 1, last.get());

        byte[] more = new byte[CHUNK + 1];
        byte[] end = more.clone();
        end[0] = SnapshotWriter.LAST;
        SnapshotReader reader = new SnapshotReader(index -> index == pieces - 1 ? end : more);
        long read = 0;
        for (int n; (n = reader.read(block)) != -1; ) {
            read += n;
        }
        assertEquals(size, read);
    }

    /** However slow the store, few pieces wait in memory. */
    @Test
    void aWriterAheadOfTheStoreWaits() throws Exception {
        int pieces = MOST * 3;
        AtomicInteger outstanding = new AtomicInteger();
        CountDownLatch lastWrite = new CountDownLatch(1);
        AtomicInteger most = new AtomicInteger();
        CountDownLatch ahead = new CountDownLatch(1); // the store starts once the writer waits for it, or has finished
        SnapshotWriter writer = new SnapshotWriter(
                new Threads() {
                    @Override
                    public <T> T await(CompletableFuture<T> future, Duration timeout)
                            throws ExecutionException, TimeoutException, InterruptedException {
                        ahead.countDown();
                        return super.await(future, timeout);
                    }
                },
                (index, piece) -> {
                    awaitLatch(ahead);
                    // Let the other workers finish out of order. An index is not a completion count.
                    if (index == 0) awaitLatch(lastWrite);
                    outstanding.decrementAndGet();
                },
                () -> true,
                MOST);
        byte[] block = new byte[CHUNK];
        for (int i = 0; i < pieces; i++) {
            most.accumulateAndGet(outstanding.incrementAndGet(), Math::max);
            writer.write(block);
        }
        ahead.countDown();
        lastWrite.countDown();
        assertEquals(pieces, writer.acknowledge().get());
        assertEquals(0, outstanding.get());
        // Waiting, in the store, and the two the writer has in hand.
        int bound = MOST + SnapshotWriter.WRITERS + 2;
        assertTrue(most.get() <= bound, most.get() + " pieces in memory");
    }

    @Test
    void aSnapshotLeftInTheMiddleNeverCounts() throws Exception {
        // The pieces are stored before write returns: nothing is left to come.
        SnapshotWriter writer = new SnapshotWriter(new Inline(), stored::put, () -> true);
        writer.write(new byte[3 * CHUNK + 1]);
        writer.close();
        assertEquals(3, stored.size());
        assertFalse(writer.written().isDone());
        assertTrue(stored.values().stream().noneMatch(SnapshotReader::last));
    }

    @Test
    void aPieceThatCannotBeStoredFailsTheSnapshotAndNotTheSubtask() throws Exception {
        RuntimeException full = new IllegalStateException("full");
        SnapshotWriter writer = new SnapshotWriter(
                new Threads(),
                (index, piece) -> {
                    if (index == 2) {
                        throw full;
                    }
                },
                () -> true,
                MOST);
        for (int i = 0; i < MOST * 3; i++) {
            writer.write(new byte[CHUNK]);
        }
        ExecutionException failure = assertThrows(
                ExecutionException.class, () -> writer.acknowledge().get());
        assertSame(full, failure.getCause());
    }

    @Test
    void aStoppedSubtaskDoesNotWaitForTheStore() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        AtomicBoolean open = new AtomicBoolean(true);
        SnapshotWriter writer = new SnapshotWriter(
                new Threads() {
                    @Override
                    public <T> T await(CompletableFuture<T> future, Duration timeout)
                            throws ExecutionException, TimeoutException, InterruptedException {
                        open.set(false); // stopped while it waits
                        return super.await(future, timeout);
                    }
                },
                (index, piece) -> awaitLatch(never),
                open::get,
                MOST);
        for (int i = 0; i < MOST * 3; i++) {
            writer.write(new byte[CHUNK]);
        }
        assertFalse(open.get());
        assertTrue(writer.acknowledge().isCompletedExceptionally());
        never.countDown();
    }

    @Test
    void anInterruptedSubtaskDropsItsSnapshotAndStaysInterrupted() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        SnapshotWriter writer =
                new SnapshotWriter(new Threads(), (index, piece) -> awaitLatch(never), () -> true, MOST);
        Thread.currentThread().interrupt();
        for (int i = 0; i < MOST * 3; i++) {
            writer.write(new byte[CHUNK]);
        }
        assertTrue(Thread.interrupted());
        assertTrue(writer.acknowledge().isCompletedExceptionally());
        never.countDown();
    }

    @Test
    void aMissingPieceIsNotTheEnd() throws IOException {
        SnapshotWriter writer = new SnapshotWriter(new Inline(), stored::put, () -> true);
        writer.write(new byte[3 * CHUNK]);
        writer.acknowledge();
        for (int missing = 0; missing < 3; missing++) {
            int gone = missing;
            assertThrows(
                    IllegalStateException.class,
                    () -> new SnapshotReader(index -> {
                                if (index == gone) {
                                    throw new IllegalStateException("missing");
                                }
                                return stored.get(index);
                            })
                            .readAllBytes());
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Runs each task in the call that starts it. */
    private static final class Inline extends Threads {
        @Override
        public void execute(String name, Runnable task) {
            task.run();
        }
    }

    private static class Threads implements ServiceScheduler {
        @Override
        public void execute(String name, Runnable task) {
            Thread.ofVirtual().name(name).start(task);
        }

        @Override
        public <T> T await(CompletableFuture<T> future) throws ExecutionException, InterruptedException {
            return future.get();
        }

        @Override
        public <T> T await(CompletableFuture<T> future, Duration timeout)
                throws ExecutionException, TimeoutException, InterruptedException {
            return future.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            throw new AssertionError();
        }

        @Override
        public Cancellable repeat(Duration period, Runnable task) {
            throw new AssertionError();
        }

        @Override
        public void sleep(Duration duration) {
            throw new AssertionError();
        }
    }
}
