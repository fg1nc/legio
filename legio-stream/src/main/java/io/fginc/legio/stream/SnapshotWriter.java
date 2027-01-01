package io.fginc.legio.stream;

import io.fginc.legio.spi.ServiceScheduler;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * The snapshot of one subtask, cut in pieces of {@value #CHUNK} bytes stored while the next ones are
 * written, {@value #WRITERS} at a time on tasks of the scheduler: the snapshot is never whole in
 * memory in one array, and can be of any size. A writer ahead of the store by {@link #WAITING} pieces
 * waits for it: a smaller snapshot only costs the time to serialize it.
 *
 * <p>The first byte of a piece says whether it is the last one. Only {@link #acknowledge} writes the
 * last one, so a snapshot left in the middle is told apart from a whole one.
 *
 * <p>One thread writes. Once a piece cannot be stored, or the subtask has stopped, the rest is
 * dropped without an error and the snapshot is never acknowledged.
 */
public final class SnapshotWriter extends OutputStream {

    /** Bytes of a snapshot per piece. */
    static final int CHUNK = 256 * 1024;

    /** Pieces of one snapshot stored at the same time. */
    static final int WRITERS = 8;

    /**
     * Pieces of one snapshot kept in memory until they are stored, besides the {@value #WRITERS} under
     * way: an eighth of the heap, and 64 MiB at least.
     */
    static final int WAITING =
            (int) Math.clamp(Runtime.getRuntime().maxMemory() / 8 / CHUNK, 256, Integer.MAX_VALUE);

    static final byte MORE = 0;
    static final byte LAST = 1;

    /** How often a writer that waits for the store looks whether its subtask has stopped. */
    private static final Duration LOOK = Duration.ofMillis(200);

    /** Keeps piece {@code index}, the first byte included; throws when it cannot. */
    interface Store {
        void put(int index, byte[] piece);
    }

    private final ServiceScheduler scheduler;
    private final Store store;
    private final BooleanSupplier open;
    private final int most;
    private final CompletableFuture<Integer> written = new CompletableFuture<>();

    /** The piece being filled, of the writing thread. */
    private byte[] piece = new byte[1024];

    private int size = 1;

    private final Deque<byte[]> waiting = new ArrayDeque<>();
    private int cut;
    private int taken;
    private int stored;
    private int writers;
    private boolean ended;
    /** Completed when a piece leaves {@link #waiting}; {@code null} when nobody waits. */
    private CompletableFuture<Void> room;

    /** @param open whether the subtask still runs */
    SnapshotWriter(ServiceScheduler scheduler, Store store, BooleanSupplier open) {
        this(scheduler, store, open, WAITING);
    }

    /** @param most how many pieces may wait for the store */
    SnapshotWriter(ServiceScheduler scheduler, Store store, BooleanSupplier open, int most) {
        this.scheduler = scheduler;
        this.store = store;
        this.open = open;
        this.most = most;
    }

    /** A snapshot nobody needs: what is written is dropped. */
    static SnapshotWriter dropped() {
        SnapshotWriter writer = new SnapshotWriter(null, null, () -> false);
        writer.drop(new CancellationException("Snapshot of no use"));
        return writer;
    }

    /** The number of pieces once {@link #acknowledge} was called and all are stored, or the first failure. */
    CompletableFuture<Integer> written() {
        return written;
    }

    @Override
    public void write(int b) throws InterruptedIOException {
        room(1);
        piece[size++] = (byte) b;
    }

    @Override
    public void write(byte[] b, int offset, int length) throws InterruptedIOException {
        Objects.checkFromIndexSize(offset, length, b.length);
        while (length > 0) {
            int n = Math.min(length, room(length));
            System.arraycopy(b, offset, piece, size, n);
            size += n;
            offset += n;
            length -= n;
        }
    }

    /** Nothing follows: the snapshot counts once its last piece is stored. Called once, without which it never does. */
    public CompletableFuture<Integer> acknowledge() throws InterruptedIOException {
        piece[0] = LAST;
        submit(Arrays.copyOf(piece, size));
        piece = null;
        return written;
    }

    /** Makes place in the piece for some of {@code wanted} bytes; returns how many fit, at least one. */
    private int room(int wanted) throws InterruptedIOException {
        if (size == CHUNK + 1) {
            submit(piece);
            piece = new byte[CHUNK + 1];
            size = 1;
        } else if (size + (long) wanted > piece.length && piece.length < CHUNK + 1) {
            long length = Math.max(2L * piece.length, size + (long) wanted);
            piece = Arrays.copyOf(piece, (int) Math.min(CHUNK + 1, length));
        }
        return piece.length - size;
    }

    /** Hands a piece to the store, once few enough wait for it. */
    private void submit(byte[] full) throws InterruptedIOException {
        while (true) {
            if (!open.getAsBoolean()) {
                drop(new CancellationException("The subtask has stopped"));
            }
            CompletableFuture<Void> freed;
            synchronized (this) {
                if (written.isDone()) {
                    return;
                }
                if (waiting.size() < most) {
                    waiting.add(full);
                    cut++;
                    ended = full[0] == LAST;
                    if (writers == WRITERS) {
                        return;
                    }
                    writers++;
                    break;
                }
                room = freed = new CompletableFuture<>();
            }
            try {
                scheduler.await(freed, LOOK);
            } catch (TimeoutException | ExecutionException e) {
                // look again
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while writing a snapshot");
            }
        }
        scheduler.execute("stream-checkpoint-write", this::storeWaiting);
    }

    private void storeWaiting() {
        while (true) {
            byte[] next;
            int index;
            CompletableFuture<Void> freed;
            synchronized (this) {
                next = waiting.poll();
                if (next == null) {
                    writers--;
                    return;
                }
                index = taken++;
                freed = room;
                room = null;
            }
            if (freed != null) {
                freed.complete(null);
            }
            try {
                store.put(index, next);
            } catch (RuntimeException e) {
                drop(e);
                continue;
            }
            boolean all;
            synchronized (this) {
                stored++;
                all = ended && stored == cut;
            }
            if (all) {
                written.complete(cut);
            }
        }
    }

    private void drop(RuntimeException why) {
        CompletableFuture<Void> freed;
        synchronized (this) {
            waiting.clear();
            freed = room;
            room = null;
        }
        written.completeExceptionally(why);
        if (freed != null) {
            freed.complete(null);
        }
    }
}
