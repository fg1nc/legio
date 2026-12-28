package io.fginc.legio.stream.api;

import java.io.Serializable;

/**
 * Handles each element of a {@link KeyedStream} with state kept per key, and timers:
 * {@link KeyedStream#process}. The state is in the memory of the subtask that owns the key and in
 * the stream's checkpoints; it comes back after a restart from the last complete checkpoint.
 *
 * <pre>{@code
 * // alert when a card is used 3 times within a minute
 * cards.keyBy(Payment::card).process((card, payment, ctx) -> {
 *     KeyedProcessFunction.ValueState<Integer> uses = ctx.state("uses");
 *     int n = uses.value() == null ? 1 : uses.value() + 1;
 *     uses.update(n);
 *     if (n == 1) ctx.registerTimer(ctx.timestamp() + 60_000);
 *     if (n == 3) ctx.emit(new Alert(card));
 * });
 * }</pre>
 *
 * <p>Calls for one subtask come one at a time; never keep state in fields of the function, which
 * would be lost on a restart and shared between keys.
 *
 * @param <K> type of the keys
 * @param <T> type of the elements
 * @param <R> type of what it emits
 */
@FunctionalInterface
public interface KeyedProcessFunction<K, T, R> extends Serializable {

    /// Handles one element of `key`.
    ///
    /// @param key key currently being processed
    /// @param element input event associated with the current key
    /// @param context per-key state, timers and output collector for this invocation
    /// @throws Exception if the user callback fails
    void process(K key, T element, Context<K, R> context) throws Exception;

    /// A timer of `key` registered with [Context#registerTimer] is due: `time` has passed on the stream's
    /// time (the watermark on event time, the clock on processing time). Nothing by default.
    ///
    /// @param key key currently being processed
    /// @param time timer timestamp in milliseconds
    /// @param context per-key state, timers and output collector for this invocation
    /// @throws Exception if the user callback fails
    default void onTimer(K key, long time, Context<K, R> context) throws Exception {}

    /** What a call sees of the stream and of its key's state. */
    interface Context<K, R> {

        /// {@return the key of the call}
        K key();

        /// {@return the event time of the element, in milliseconds since the epoch; the timer's time in
        /// {@link #onTimer}; {@link Long#MIN_VALUE} when the element has none}
        long timestamp();

        /// {@return the watermark of the subtask; {@link Long#MIN_VALUE} before the first}
        long watermark();

        /// {@return the member's clock, in milliseconds since the epoch}
        long processingTime();

        /// The state named `name` of the key, created empty on first use. Its value must be serializable
        /// by the node's [io.fginc.legio.spi.Serializer].
        ///
        /// @param <S> type stored independently for each key
        /// @param name state identifier shared by callbacks for this operator
        /// @return the named state scoped to this key
        <S> ValueState<S> state(String name);

        /// Calls [#onTimer] for this key once the stream's time passes `time`: the watermark on event
        /// time, the clock on processing time. One timer per key and time.
        ///
        /// @param time timer timestamp in milliseconds
        void registerTimer(long time);

        /// Removes the timer of this key at `time`, if any.
        ///
        /// @param time timer timestamp in milliseconds
        void deleteTimer(long time);

        /// Sends `element` downstream, at the event time of the call.
        ///
        /// @param element output to send downstream
        void emit(R element);
    }

    /** One value of a key's state. */
    interface ValueState<S> {

        /// {@return the value; {@code null} when there is none}
        S value();

        /// Replaces the value; `null` clears it.
        ///
        /// @param value replacement state for the current key
        void update(S value);

        /** Removes the value. */
        default void clear() {
            update(null);
        }
    }
}
