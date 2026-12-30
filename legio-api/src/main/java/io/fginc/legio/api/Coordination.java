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

    int availablePermits(String name) throws IOException, InterruptedException;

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
