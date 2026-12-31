package io.fginc.legio.ids;

import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.UnknownOutcomeException;
import java.util.Objects;

/**
 * Positive 64-bit IDs, distinct across members and clients sharing the same CP state.
 * Keep one generator and share it across threads. Each generator reserves disjoint blocks of
 * {@value #BLOCK_SIZE} IDs by advancing a CP reference. IDs increase on this generator only.
 * They do not encode a wall clock or a machine identity. A restart discards unused IDs.
 *
 * <p>Dedicate the atomic reference {@code legio.long-ids.v1} to this allocator. Never write,
 * reset or roll it back. A complete cluster restart requires preserved Raft journals for
 * uniqueness to continue. Do not fork a process image with an outstanding block.
 *
 * <pre>{@code
 * LongIds orders = LongIds.on(legio);
 * long orderId = orders.nextLong();
 * }</pre>
 */
public final class LongIds {
    static final int BLOCK_SIZE = 4096;
    private static final int MAX_ATTEMPTS = 64;
    private final LegioReference<Long> allocation;
    private long last;
    private long through;

    LongIds(LegioReference<Long> allocation) {
        this.allocation = Objects.requireNonNull(allocation);
    }

    /**
     * Creates an independent generator for a member or Nuntius client. The first call to
     * {@link #nextLong()} reserves the first block for this instance.
     *
     * @param legio member or client with access to CP references (operator token over HTTP)
     * @return a thread-safe generator
     */
    public static LongIds on(Legio legio) {
        return new LongIds(legio.atomicReference("legio.long-ids.v1", Codec.LONG));
    }

    /**
     * Only a new block needs a CP majority. With a block in hand this method runs locally,
     * even if disconnected. After an uncertain reservation no ID from that attempt is issued.
     *
     * @return a positive number up to and including {@link Long#MAX_VALUE}
     * @throws IllegalStateException if the sequence is exhausted or the reference regressed
     * @throws UnknownOutcomeException if a reservation may have succeeded but its reply was lost
     * @throws LegioException if the reservation failed or {@value #MAX_ATTEMPTS} consecutive
     *         reservations lost to competing generators
     */
    public synchronized long nextLong() {
        if (last == through) reserve();
        return ++last;
    }

    private void reserve() {
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            Long observed = allocation.get();
            long previous = observed == null ? 0 : observed;
            if (previous < through || (observed != null && previous == 0)) {
                throw new IllegalStateException("Invalid or regressed ID allocation");
            }
            if (previous == Long.MAX_VALUE) throw new IllegalStateException("Numeric IDs exhausted");
            long end = previous + Math.min(BLOCK_SIZE, Long.MAX_VALUE - previous);
            // Publish a block to local callers only after a confirmed win. Seeing the proposed
            // end later does not prove which generator won the block.
            if (allocation.compareAndSet(observed, end)) {
                last = previous;
                through = end;
                return;
            }
        }
        throw new LegioException("Could not reserve a numeric ID block due to contention");
    }
}
