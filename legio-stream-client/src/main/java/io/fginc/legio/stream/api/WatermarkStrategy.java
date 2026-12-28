package io.fginc.legio.stream.api;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;

/**
 * How a stream tells the time of its elements, and how far that time has gone: the watermark.
 *
 * <pre>{@code
 * // processing time: windows follow the clock of the member that computes them
 * streams.from(source, WatermarkStrategy.none());
 * // event time from the element, elements up to 5 s late in their split, a split silent 1 min is idle
 * streams.from(source, WatermarkStrategy.<Click>eventTime(Click::millis, Duration.ofSeconds(5))
 *         .withIdleTimeout(Duration.ofMinutes(1)));
 * }</pre>
 *
 * <p><b>Event time.</b> An element's time comes from {@link #eventTime(Timestamps, Duration)
 * the extractor}, or else from the source when it emits it with a time ({@link
 * StreamSource.Emitter#emit(Object, long)}). The watermark of a split is the greatest time it has
 * read minus the allowed out-of-orderness: the stream then expects no element older than that
 * from the split. A subtask's watermark is the smallest of its inputs' (its splits, or the
 * subtasks upstream); a split whose reads have given nothing for {@link #idleTimeout()} is idle and
 * left out, so that a silent split does not hold every window back. Only reads that return nothing
 * count: a split that is slow, or that waits for a busy subtask downstream, is never idle. When all
 * inputs are idle the watermark goes to the highest of theirs, then stays there.
 *
 * <p><b>Pitfall.</b> An element older than the watermark is late: windows that already fired
 * ignore it, unless the window allows some lateness. Give a bound that covers the disorder of the
 * source, not more: the windows fire that much later.
 *
 * @param <T> type of the elements
 */
public final class WatermarkStrategy<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Gives the event time of an element, in milliseconds since the epoch. */
    @FunctionalInterface
    public interface Timestamps<T> extends Serializable {
        /// Extracts this element's event time in milliseconds since the Unix epoch.
        ///
        /// @param element next input event
        /// @return event time in milliseconds since the Unix epoch
        long timestamp(T element);
    }

    private final boolean eventTime;
    private final Timestamps<? super T> timestamps;
    private final Duration maxOutOfOrderness;
    private final Duration idleTimeout;

    private WatermarkStrategy(
            boolean eventTime, Timestamps<? super T> timestamps, Duration maxOutOfOrderness, Duration idleTimeout) {
        this.eventTime = eventTime;
        this.timestamps = timestamps;
        this.maxOutOfOrderness = maxOutOfOrderness;
        this.idleTimeout = idleTimeout;
    }

    /// No event time: windows and timers use processing time, the clock of the member that runs them.
    /// Elements still carry the time their source gives, if any, but no watermark moves.
    ///
    /// @param <T> input event type
    /// @return a processing-time strategy
    public static <T> WatermarkStrategy<T> none() {
        return new WatermarkStrategy<>(false, null, Duration.ZERO, null);
    }

    /// Event time given by the source with each element ([StreamSource.Emitter#emit(Object, long)]); an
    /// element without one takes the time it was read.
    ///
    /// @param <T> input event type
    /// @param maxOutOfOrderness how late an element may come after a newer one of the same split
    /// @return a strategy that tracks event time for each split
    public static <T> WatermarkStrategy<T> eventTime(Duration maxOutOfOrderness) {
        return new WatermarkStrategy<>(true, null, nonNegative(maxOutOfOrderness), null);
    }

    /// Event time given by `timestamps`, which wins over the time the source gives.
    ///
    /// @param <T> input event type
    /// @param timestamps function extracting an event time in epoch milliseconds
    /// @param maxOutOfOrderness how late an element may come after a newer one of the same split
    /// @return a strategy that tracks event time for each split
    public static <T> WatermarkStrategy<T> eventTime(Timestamps<? super T> timestamps, Duration maxOutOfOrderness) {
        return new WatermarkStrategy<>(
                true, Objects.requireNonNull(timestamps, "timestamps"), nonNegative(maxOutOfOrderness), null);
    }

    /// This strategy, where a split whose reads emit nothing for `timeout` is idle: left out of the
    /// watermark until it emits again. Time spent emitting or waiting downstream does not count. Without
    /// it a split never idles.
    ///
    /// @param timeout silence after which a split stops holding back the watermark
    /// @return a copy using the specified inactivity threshold
    public WatermarkStrategy<T> withIdleTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("A positive idle timeout: " + timeout);
        }
        return new WatermarkStrategy<>(eventTime, timestamps, maxOutOfOrderness, timeout);
    }

    /// {@return whether the stream runs on event time; {@code false} for {@link #none()}}
    public boolean isEventTime() {
        return eventTime;
    }

    /// {@return how late an element may come after a newer one of the same split; zero for {@link
    /// #none()}}
    public Duration maxOutOfOrderness() {
        return maxOutOfOrderness;
    }

    /// {@return after how long without an element a split is idle; {@code null} when it never is}
    public Duration idleTimeout() {
        return idleTimeout;
    }

    /** The event time of {@code element}: the extractor's, or else {@code given} (the source's). */
    long timestamp(T element, long given) {
        return timestamps == null ? given : timestamps.timestamp(element);
    }

    private static Duration nonNegative(Duration d) {
        Objects.requireNonNull(d, "maxOutOfOrderness");
        if (d.isNegative()) {
            throw new IllegalArgumentException("A negative out-of-orderness: " + d);
        }
        return d;
    }

    @Override
    public String toString() {
        if (!eventTime) {
            return "processing time";
        }
        return "event time, out of order " + maxOutOfOrderness + (idleTimeout == null ? "" : ", idle " + idleTimeout);
    }
}
