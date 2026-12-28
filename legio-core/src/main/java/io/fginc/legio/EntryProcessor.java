package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.io.Serializable;

/**
 * Code that reads and changes one entry of a {@link LegioMap} on the entry's primary member,
 * atomically, in one round trip: {@link LegioMap#executeOnKey}.
 *
 * <pre>{@code
 * LegioMap<String, Integer> stock = legio.memberMap("stock");
 * int left = stock.executeOnKey("apples", entry -> {
 *     int n = entry.exists() ? entry.value() : 0;
 *     entry.setValue(n - 1);          // stored on the primary, then copied to the backups
 *     return n - 1;                   // sent back to the caller
 * });
 * }</pre>
 *
 * <p><b>Where it runs.</b> On the key's primary, under the lock of the key's partition: no other
 * write of the partition comes in between, so a read-modify-write needs no compare-and-set loop.
 * The backups receive the value the processor wrote, never the processor. Keep it short; it must
 * not wait nor call the cluster (no map operation inside: the partition is locked).
 *
 * <p><b>How it travels.</b> Like a {@link Mandatum}: Java serialization, captured variables
 * included (a lambda is serializable as soon as its target type is {@code EntryProcessor}). The
 * primary deserializes the processor, the key and the value: their classes must be on its
 * classpath, or come from an application deployed with {@link Applications#processor}. The
 * result goes back through the configured {@link io.fginc.legio.spi.Serializer}; {@code null} is allowed.
 *
 * <p><b>Failures.</b> An exception thrown by {@link #process} writes nothing and is thrown by the
 * caller's {@code executeOnKey} (a checked one wrapped in a {@link LegioException}).
 * {@code executeOnKey} runs the processor at most once: when its answer is lost (the primary fails
 * after running it, or does not answer within {@code callTimeout}), the caller throws an
 * {@link UnknownOutcomeException}, never runs it again. {@code executeOnKeys}
 * and {@code executeOnEntries} send the keys of a member that did not answer to the next primary
 * with the default consistency: there a processor may run twice.
 *
 * <p>Refused on encrypted maps: the members never hold their keys.
 *
 * @param <K> key type
 * @param <V> value type
 * @param <R> result type
 */
@FunctionalInterface
public interface EntryProcessor<K, V, R> extends Serializable {

    /// Runs on the primary; returns the result sent back to the caller.
    ///
    /// @param entry mutable view of the entry on its primary
    /// @return the value to send back to the caller
    /// @throws Exception if processing fails
    R process(Entry<K, V> entry) throws Exception;

    /**
     * The entry as the processor sees it. Changes are kept only when {@link #process} returns
     * normally; the last call to {@link #setValue} or {@link #remove} wins.
     */
    interface Entry<K, V> {

        /// {@return the key of the entry currently being processed}
        K key();

        /// {@return the current value; {@code null} when the key is absent or expired}
        V value();

        /// {@return whether the key has a value}
        boolean exists();

        /// Stores `value` (not null) when the processor returns. Like `put`, the new value takes the map's
        /// time to live.
        ///
        /// @param value value to store when processing completes
        void setValue(V value);

        /**
         * Stores {@code value} (not null) when the processor returns, expiring {@code ttl} after
         * this write ({@link java.time.Duration#ZERO}: never, whatever the map's default time to
         * live), like {@link LegioMap#put(Object, Object, java.time.Duration)}.
         *
         * @throws IllegalArgumentException when {@code ttl} is negative
         */
        void setValue(V value, java.time.Duration ttl);

        /** Removes the key when the processor returns. */
        void remove();
    }
}
