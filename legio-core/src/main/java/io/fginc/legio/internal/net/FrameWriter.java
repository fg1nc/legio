package io.fginc.legio.internal.net;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Writes the frames of one connection. Any thread hands frames over with {@link #write}; only one
 * sender at a time writes to the stream, in queue order.
 *
 * <p>The sender flushes only when no frame is waiting: frames handed over during a write share the
 * next flush, one system call (one TLS record) instead of one per frame, and a lone frame is flushed
 * at once. It never waits for a frame with bytes left in the buffer.
 *
 * <p>The queue is bounded: past {@link #MAX_QUEUED} bytes, {@link #write} waits for room, so callers
 * go no faster than the peer reads. A write that stops advancing shows in {@link #stalledFor}; the
 * owner of the connection then closes the socket, which makes {@link #run} fail, and calls {@link
 * #stop}, which releases the callers waiting for room.
 */
final class FrameWriter {

    /** Bytes that may wait behind the frame being written; one frame larger than this waits alone. */
    static final int MAX_QUEUED = 1 << 20;
    /** A body goes to the stream by slices of this, each of them progress for {@link #stalledFor}. */
    static final int SLICE = 128 * 1024;

    // A single short batch amid a burst should not cause two extra thread wakeups.
    static final int ISOLATED_BATCHES = 16;

    private record Frame(long id, byte kind, byte[] body) {}

    private final DataOutputStream out;
    private final byte version;
    private final int header;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition bulk = lock.newCondition();
    private final Condition single = lock.newCondition();
    // Only the owner may take a batch or hand off the stream. Both happen under lock,
    // after the last write and flush have returned. Producers only signal the owner.
    private Condition turn;
    private int singles;
    private final boolean adaptive;
    private final Condition room = lock.newCondition();
    /** Guarded by {@link #lock}, like the three fields below. */
    private ArrayDeque<Frame> queue = new ArrayDeque<>();

    private long queued;
    private boolean finished;
    private boolean stopped;

    /** Whether {@link #run} is inside a write, and when that write last advanced. */
    private volatile boolean writing;

    private volatile long advancedAt;

    /**
     * @param out     the buffered stream of the connection; used only by {@link #run}
     * @param version the frame version negotiated for the connection
     */
    FrameWriter(OutputStream out, byte version) {
        this(out, version, false);
    }

    FrameWriter(OutputStream out, byte version, boolean adaptive) {
        this.turn = adaptive ? single : bulk;
        this.adaptive = adaptive;
        this.out = out instanceof DataOutputStream data ? data : new DataOutputStream(out);
        this.version = version;
        this.header = FrameVersion.headerSize(version);
    }

    /**
     * Hands over one frame: {@code int length | long id | byte kind | [byte version] | body}. Returns
     * before it is written; {@code body} must not change afterwards. Waits while the queue is full.
     *
     * @throws IOException when the writer has ended: the frame will not be written
     */
    void write(long id, byte kind, byte[] body) throws IOException {
        long bytes = (long) Integer.BYTES + header + body.length;
        lock.lock();
        try {
            // A frame larger than the budget can still make progress, but only on its own.
            while (!finished && !queue.isEmpty() && queued + bytes > MAX_QUEUED) {
                room.awaitUninterruptibly();
            }
            if (finished) {
                throw new IOException("connection closed");
            }
            queue.add(new Frame(id, kind, body));
            queued += bytes;
            if (queue.size() == 1) {
                turn.signal();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * One platform sender per connection, plus a virtual sender for isolated frames when
     * adaptive mode is enabled. Both exit on {@link #stop}, or after draining on {@link #finish}.
     *
     * @throws IOException when the stream fails; the connection is then unusable
     */
    void run(boolean isolated) throws IOException {
        Condition mine = isolated ? single : bulk;
        ArrayDeque<Frame> batch = new ArrayDeque<>();
        while ((batch = next(batch, mine)) != null) {
            advancedAt = System.nanoTime();
            writing = true;
            try {
                for (Frame frame = batch.poll(); frame != null; frame = batch.poll()) {
                    write(frame);
                }
                if (!waiting()) {
                    out.flush();
                }
            } finally {
                writing = false;
            }
        }
    }

    /** The frames waiting, in exchange for the {@code empty} queue; {@code null} at the end. */
    private ArrayDeque<Frame> next(ArrayDeque<Frame> empty, Condition mine) {
        lock.lock();
        try {
            while (true) {
                if (stopped || (finished && (queue.isEmpty() || turn != mine))) {
                    return null;
                }
                if (turn == mine && !queue.isEmpty()) {
                    // After finish the other sender may already have exited.
                    if (finished || !adaptive || !handoff()) {
                        break;
                    }
                }
                mine.awaitUninterruptibly();
            }
            ArrayDeque<Frame> batch = queue;
            queue = empty;
            queued = 0;
            room.signalAll();
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /** Called with the lock held by the current owner, between two batches. */
    private boolean handoff() {
        if (queue.size() > 1) {
            singles = 0;
            if (turn == bulk) return false;
            turn = bulk;
        } else {
            if (turn == single || ++singles < ISOLATED_BATCHES) return false;
            turn = single;
        }
        turn.signal();
        return true;
    }

    private boolean waiting() {
        lock.lock();
        try {
            return !queue.isEmpty() && !stopped;
        } finally {
            lock.unlock();
        }
    }

    private void write(Frame frame) throws IOException {
        byte[] body = frame.body();
        out.writeInt(header + body.length);
        out.writeLong(frame.id());
        out.writeByte(frame.kind());
        if (version > 1) {
            out.writeByte(version);
        }
        for (int from = 0; from < body.length; from += SLICE) {
            out.write(body, from, Math.min(SLICE, body.length - from));
            advancedAt = System.nanoTime();
        }
    }

    /** Frame bytes waiting for the next batch. Never holds the lock during socket I/O. */
    long queuedBytes() {
        lock.lock();
        try {
            return queued;
        } finally {
            lock.unlock();
        }
    }

    /** Nanoseconds since the write in progress last advanced; 0 when none is in progress. */
    long stalledFor() {
        long since = advancedAt;
        return writing ? Math.max(0, System.nanoTime() - since) : 0;
    }

    /** Refuses new frames; {@link #run} returns once those already handed over are written. */
    void finish() {
        end(false);
    }

    /** Refuses new frames and drops those not yet written. */
    void stop() {
        end(true);
    }

    private void end(boolean drop) {
        lock.lock();
        try {
            finished = true;
            if (drop) {
                stopped = true;
                queue.clear();
                queued = 0;
            }
            bulk.signalAll();
            single.signalAll();
            room.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
