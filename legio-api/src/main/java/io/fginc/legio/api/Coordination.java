package io.fginc.legio.api;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/** An independent CP owner. One session is one logical lock owner even when shared between threads.
 * Use a separate session for each contender. Operations refresh the lease. Call renew during long idle
 * periods. Expiry releases locks and permits. Never reuse a fence after loss of the session. */
public interface Coordination extends AutoCloseable {
    final class Lost extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public Lost() {
            super("CP session closed or expired");
        }
    }

    static long leaseMillis(Duration lease) {
        if (lease.compareTo(Duration.ofSeconds(1)) < 0 || lease.compareTo(Duration.ofMinutes(5)) > 0)
            throw new IllegalArgumentException("Expected a lease of 1 to 300 seconds");
        return lease.toMillis();
    }

    record Update(String map, String key, String expected, String value) {
        public Update {
            Objects.requireNonNull(map, "map");
            Objects.requireNonNull(key, "key");
        }
    }

    void renew() throws IOException, InterruptedException;
    /** Returns a positive fence on acquisition, zero on timeout. A repeated acquisition is reentrant. */
    long tryLock(String name, Duration timeout) throws IOException, InterruptedException;

    void unlock(String name) throws IOException, InterruptedException;

    boolean isLocked(String name) throws IOException, InterruptedException;

    boolean initSemaphore(String name, int permits) throws IOException, InterruptedException;

    boolean tryAcquire(String name, int permits, Duration timeout) throws IOException, InterruptedException;

    void release(String name, int permits) throws IOException, InterruptedException;

    /** Permits free now. Below 0 after {@link #reducePermits} removed more than were free. */
    int availablePermits(String name) throws IOException, InterruptedException;

    /** {@link #tryAcquire(String, int, Duration)} for one permit. */
    default boolean tryAcquire(String name, Duration timeout) throws IOException, InterruptedException {
        return tryAcquire(name, 1, timeout);
    }

    /** {@link #release(String, int)} for one permit. */
    default void release(String name) throws IOException, InterruptedException {
        release(name, 1);
    }

    /**
     * Takes every free permit for this session, without waiting. Takes none while an earlier demand
     * waits: the free permits are kept for its turn. If the answer is lost, close the session to give
     * back what it may have taken.
     *
     * @return the number of permits taken, 0 or more
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_SEMAPHORE_PERMITS}
     */
    default int drainPermits(String name) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_SEMAPHORE_PERMITS, null);
    }

    /**
     * Adds permits to an initialized semaphore, for any session. The demands that wait and can now go
     * are served at once, in their turn. The total, free and held permits together, cannot exceed
     * {@link Integer#MAX_VALUE}: beyond, or before {@link #initSemaphore}, the change is refused.
     *
     * @param permits 0 or more
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_SEMAPHORE_PERMITS}
     */
    default void increasePermits(String name, int permits) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_SEMAPHORE_PERMITS, null);
    }

    /**
     * Removes permits from an initialized semaphore, without waiting and without taking any back from
     * its holders: when fewer are free, {@link #availablePermits} falls below 0 and the next releases fill
     * the gap first. Refused, with no change, when the semaphore has fewer permits, free and held together.
     *
     * @param permits 0 or more
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_SEMAPHORE_PERMITS}
     */
    default void reducePermits(String name, int permits) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_SEMAPHORE_PERMITS, null);
    }

    long get(String name) throws IOException, InterruptedException;

    void set(String name, long value) throws IOException, InterruptedException;

    long addAndGet(String name, long delta) throws IOException, InterruptedException;

    long getAndAdd(String name, long delta) throws IOException, InterruptedException;

    boolean compareAndSet(String name, long expected, long update) throws IOException, InterruptedException;

    String mapGet(String name, String key) throws IOException, InterruptedException;

    String mapPut(String name, String key, String value) throws IOException, InterruptedException;

    String mapRemove(String name, String key) throws IOException, InterruptedException;

    boolean mapCompareAndSet(String name, String key, String expected, String update)
            throws IOException, InterruptedException;

    /**
     * Writes {@code value} if the key is absent, in one atomic step of the CP group: among concurrent
     * calls exactly one gets null. If the answer is lost, read the key before calling again: it may hold
     * {@code value} already, and a second call would find it.
     *
     * @return null if this call created the entry, or the value that was already there
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_MAP_WRITES}
     */
    default String mapPutIfAbsent(String name, String key, String value) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_MAP_WRITES, null);
    }

    /**
     * {@link #mapPut} without the previous value, which is not even read: a value that is not text is
     * replaced too, where {@link #mapPut} refuses.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_MAP_WRITES}
     */
    default void mapSet(String name, String key, String value) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_MAP_WRITES, null);
    }

    /**
     * {@link #mapRemove} without the previous value, which is not even read: a value that is not text is
     * removed too, where {@link #mapRemove} refuses.
     *
     * @throws UnsupportedCapabilityException without {@link Capabilities#CP_MAP_WRITES}
     */
    default void mapDelete(String name, String key) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.CP_MAP_WRITES, null);
    }

    int mapSize(String name) throws IOException, InterruptedException;

    List<String> mapKeys(String name) throws IOException, InterruptedException;
    /** Atomically compare and update up to 64 CP entries. Null denotes absence or removal. */
    boolean transact(List<Update> updates) throws IOException, InterruptedException;

    /** Typed view of a CP map, valid as long as this session. The codecs run in the caller's JVM. */
    default <K, V> SessionMap<K, V> map(String name, Codec<K> keys, Codec<V> values) {
        return new EncodedServices.Entries<>(this, name, keys, values);
    }

    @Override
    void close() throws IOException;
}
