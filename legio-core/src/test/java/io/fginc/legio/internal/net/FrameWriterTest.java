package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

class FrameWriterTest {

    @Test
    void aLoneWriterFlushesEveryFrame() throws Exception {
        Socketish socket = new Socketish(0);
        FrameWriter writer = new FrameWriter(new BufferedOutputStream(socket, 64 * 1024), (byte) 2);
        Thread loop = start(writer);
        for (int i = 0; i < 100; i++) {
            writer.write(i, (byte) 0, new byte[] {(byte) i});
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (socket.flushes() <= i && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertEquals(i + 1, socket.frames((byte) 2).size(), "frame " + i + " left in the buffer");
        }
        writer.finish();
        loop.join();
        assertEquals(100, socket.flushes());
    }

    @Test
    void burstsAndIsolatedFramesShareOneOrderedStream() throws Exception {
        BlockingQueue<Boolean> flushes = new LinkedBlockingQueue<>();
        CountDownLatch resume = new CountDownLatch(1);
        Socketish socket = new Socketish(0) {
            @Override
            public void flush() {
                super.flush();
                flushes.add(Thread.currentThread().isVirtual());
                try {
                    assertTrue(resume.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            }
        };
        var writer = new FrameWriter(socket, (byte) 2, true);
        var bulk = start(writer);
        var isolated = Thread.ofVirtual().start(() -> pump(writer, true));
        List<Long> sent = new ArrayList<>();
        try {
            writer.write(0, (byte) 0, new byte[1]);
            sent.add(0L);
            assertEquals(Boolean.TRUE, flushes.poll(5, TimeUnit.SECONDS));
            // Both frames queue while the first flush still owns the stream.
            for (long i = 1; i <= 2; i++) {
                writer.write(i, (byte) 0, new byte[1]);
                sent.add(i);
            }
            assertTrue(flushes.isEmpty());
            resume.countDown();
            assertEquals(Boolean.FALSE, flushes.poll(5, TimeUnit.SECONDS));
            for (int i = 1; i <= FrameWriter.ISOLATED_BATCHES + 4; i++) {
                long id = i + 2;
                writer.write(id, (byte) 0, new byte[1]);
                sent.add(id);
                assertEquals(i >= FrameWriter.ISOLATED_BATCHES, flushes.poll(5, TimeUnit.SECONDS));
            }
            writer.finish();
            assertTrue(isolated.join(Duration.ofSeconds(5)));
            assertTrue(bulk.join(Duration.ofSeconds(5)));
            assertEquals(sent, socket.frames((byte) 2));
        } finally {
            resume.countDown();
            writer.stop();
        }
    }

    @Test
    void stopDuringAnIsolatedFlushReleasesTheOtherSenderAndDropsTheBurst() throws Exception {
        CountDownLatch flushing = new CountDownLatch(1);
        var resume = new CompletableFuture<Void>();
        Socketish socket = new Socketish(0) {
            @Override
            public void flush() {
                super.flush();
                flushing.countDown();
                resume.join();
            }
        };
        var writer = new FrameWriter(socket, (byte) 2, true);
        var bulk = start(writer);
        var isolated = Thread.ofVirtual().start(() -> pump(writer, true));
        try {
            writer.write(1, (byte) 0, new byte[1]);
            assertTrue(flushing.await(5, TimeUnit.SECONDS));
            writer.write(2, (byte) 0, new byte[1]);
            writer.write(3, (byte) 0, new byte[1]);
            assertTrue(writer.stalledFor() > 0);
            assertEquals(2L * (Integer.BYTES + FrameVersion.headerSize((byte) 2) + 1), writer.queuedBytes());
            writer.stop();
            assertEquals(0, writer.queuedBytes());
            assertTrue(bulk.join(Duration.ofSeconds(5)));
            assertThrows(IOException.class, () -> writer.write(4, (byte) 0, new byte[1]));
        } finally {
            writer.stop();
            resume.complete(null);
        }
        assertTrue(isolated.join(Duration.ofSeconds(5)));
        assertEquals(0, writer.stalledFor());
        assertEquals(List.of(1L), socket.frames((byte) 2));
    }

    @Test
    void finishingBeforeTheSendersStartStillDrainsTheQueue() throws Exception {
        Socketish socket = new Socketish(0);
        var writer = new FrameWriter(socket, (byte) 1, true);
        writer.write(1, (byte) 0, new byte[1]);
        writer.write(2, (byte) 0, new byte[1]);
        writer.finish();
        var bulk = start(writer);
        var isolated = Thread.ofVirtual().start(() -> pump(writer, true));
        assertTrue(isolated.join(Duration.ofSeconds(5)));
        assertTrue(bulk.join(Duration.ofSeconds(5)));
        assertEquals(List.of(1L, 2L), socket.frames((byte) 1));
    }

    @Test
    void concurrentWritersShareFlushesAndLeaveNothingInTheBuffer() throws Exception {
        stress(false);
        stress(true);
    }

    private static void stress(boolean adaptive) throws Exception {
        // Each flush costs a system call (and a TLS record); the socket here makes it slow enough
        // that frames pile up behind the one being flushed.
        Socketish socket = new Socketish(200_000);
        FrameWriter writer = new FrameWriter(new BufferedOutputStream(socket, 64 * 1024), (byte) 2, adaptive);
        Thread loop = start(writer);
        Thread isolated = adaptive ? Thread.ofVirtual().start(() -> pump(writer, true)) : null;
        int threads = 16;
        int perThread = 200;
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> workers = new ArrayList<>();
        List<Throwable> failures = java.util.Collections.synchronizedList(new ArrayList<>());
        for (int t = 0; t < threads; t++) {
            int base = t * perThread;
            workers.add(Thread.ofPlatform().start(() -> {
                try {
                    go.await();
                    for (int i = 0; i < perThread; i++) {
                        writer.write(base + i, (byte) 0, new byte[] {(byte) i, 1, 2, 3});
                    }
                } catch (Throwable e) {
                    failures.add(e);
                }
            }));
        }
        go.countDown();
        for (Thread w : workers) {
            w.join();
        }
        assertEquals(List.of(), failures);

        // Finishing writes what was handed over, and nothing more is accepted.
        writer.finish();
        assertTrue(loop.join(Duration.ofSeconds(5)));
        if (isolated != null) assertTrue(isolated.join(Duration.ofSeconds(5)));
        assertThrows(IOException.class, () -> writer.write(-1, (byte) 0, new byte[1]));
        List<Long> ids = socket.frames((byte) 2);
        assertEquals(threads * perThread, ids.size(), "frames left in the buffer");
        assertEquals(threads * perThread, new HashSet<>(ids).size());
        assertTrue(
                socket.flushes() < threads * perThread / 2,
                socket.flushes() + " flushes for " + threads * perThread + " frames: frames did not share them");
    }

    @Test
    void aFullQueueMakesTheCallerWaitAndStopReleasesIt() throws Exception {
        // Nothing runs the writer: the queue fills up.
        FrameWriter writer = new FrameWriter(OutputStream.nullOutputStream(), (byte) 2);
        writer.write(1, (byte) 0, new byte[FrameWriter.MAX_QUEUED]);
        CompletableFuture<Throwable> outcome = new CompletableFuture<>();
        Thread caller = Thread.ofPlatform().start(() -> {
            try {
                writer.write(2, (byte) 0, new byte[1]);
                outcome.complete(null);
            } catch (IOException e) {
                outcome.complete(e);
            }
        });
        assertFalse(caller.join(Duration.ofMillis(200)), "the queue has no bound");
        writer.stop();
        assertInstanceOf(IOException.class, outcome.get(5, TimeUnit.SECONDS));
        writer.run(false); // returns at once: stopped
    }

    @Test
    void theNextFrameMustFitIncludingItsLengthPrefix() throws Exception {
        for (byte version : new byte[] {1, 2}) {
            int header = Integer.BYTES + FrameVersion.headerSize(version);
            // Leave room for the second frame except for the length prefix.
            checkBackpressure(version, FrameWriter.MAX_QUEUED - 2 * header, 1);
        }
    }

    @Test
    void anOversizedFrameMustWaitForAnEmptyQueue() throws Exception {
        checkBackpressure((byte) 2, 1, FrameWriter.MAX_QUEUED);
    }

    private static void checkBackpressure(byte version, int first, int second) throws Exception {
        Socketish socket = new Socketish(0);
        FrameWriter writer = new FrameWriter(socket, version);
        writer.write(1, (byte) 0, new byte[first]);
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> accepted = new CompletableFuture<>();
        Thread caller = Thread.ofPlatform().daemon().start(() -> {
            try {
                byte[] body = new byte[second];
                started.countDown();
                writer.write(2, (byte) 0, body);
                accepted.complete(null);
            } catch (IOException e) {
                accepted.completeExceptionally(e);
            }
        });
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertFalse(caller.join(Duration.ofMillis(200)), "second frame exceeded the remaining space");
            Thread loop = start(writer);
            accepted.get(5, TimeUnit.SECONDS);
            writer.finish();
            assertTrue(loop.join(Duration.ofSeconds(5)));
            assertEquals(List.of(1L, 2L), socket.frames(version));
        } finally {
            writer.stop();
        }
    }

    private static Thread start(FrameWriter writer) {
        return Thread.ofPlatform().daemon().start(() -> pump(writer, false));
    }

    private static void pump(FrameWriter writer, boolean isolated) {
        try {
            writer.run(isolated);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** The far end of a connection: keeps what reached it and counts flushes, each slowed by {@code flushNanos}. */
    private static class Socketish extends OutputStream {
        private final ByteArrayOutputStream received = new ByteArrayOutputStream();
        private final long flushNanos;
        private int flushes;

        Socketish(long flushNanos) {
            this.flushNanos = flushNanos;
        }

        @Override
        public synchronized void write(int b) {
            received.write(b);
        }

        @Override
        public synchronized void write(byte[] b, int off, int len) {
            received.write(b, off, len);
        }

        @Override
        public void flush() {
            synchronized (this) {
                flushes++;
            }
            if (flushNanos > 0) {
                LockSupport.parkNanos(flushNanos);
            }
        }

        synchronized int flushes() {
            return flushes;
        }

        /** The ids of the whole frames received, in order; fails on a torn frame. */
        synchronized List<Long> frames(byte version) throws IOException {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(received.toByteArray()));
            List<Long> ids = new ArrayList<>();
            Set<Long> seen = new HashSet<>();
            while (in.available() > 0) {
                int length = in.readInt();
                long id = in.readLong();
                in.readByte();
                FrameVersion.check(version, in);
                in.readFully(new byte[length - FrameVersion.headerSize(version)]);
                assertTrue(seen.add(id), "frame " + id + " twice");
                ids.add(id);
            }
            return ids;
        }
    }
}
