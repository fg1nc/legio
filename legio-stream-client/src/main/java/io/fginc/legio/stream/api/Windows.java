package io.fginc.legio.stream.api;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;

/**
 * How a {@link KeyedStream} cuts each key's elements into windows of time, for {@link
 * KeyedStream#window}.
 *
 * <pre>{@code
 * Windows.tumbling(Duration.ofMinutes(1))                          // [0:00, 0:01), [0:01, 0:02)...
 * Windows.sliding(Duration.ofMinutes(10), Duration.ofMinutes(1))   // 10 min windows, one per minute
 * Windows.session(Duration.ofSeconds(30))                          // until 30 s without an element
 * Windows.tumbling(Duration.ofSeconds(5)).onProcessingTime()       // by the clock, not event time
 * }</pre>
 *
 * <p>Windows are on event time by default: an element goes in the windows of its event time and a
 * window fires once the watermark passes its end. With {@link #onProcessingTime()}, an element goes
 * in the windows of the time it is processed and a window fires when the member's clock passes its
 * end. Windows start at multiples of their slide since the epoch, in UTC.
 */
public final class Windows implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The kinds of windows. */
    public enum Kind {
        /** Adjacent, non-overlapping windows of fixed duration. */
        TUMBLING,
        /** Fixed-duration windows starting at each slide interval. A record may belong to several windows. */
        SLIDING,
        /** Per-key windows separated by a period of inactivity. */
        SESSION
    }

    private final Kind kind;
    private final long size;
    private final long slide;
    private final boolean processingTime;

    private Windows(Kind kind, long size, long slide, boolean processingTime) {
        this.kind = kind;
        this.size = size;
        this.slide = slide;
        this.processingTime = processingTime;
    }

    /// Windows of `size` one after the other, each element in exactly one.
    ///
    /// @param size duration of each window
    /// @return fixed windows without overlap
    public static Windows tumbling(Duration size) {
        long s = positive(size, "size");
        return new Windows(Kind.TUMBLING, s, s, false);
    }

    /// Windows of `size` starting every `slide`: an element is in `size / slide` windows.
    ///
    /// @param size duration of each window
    /// @param slide interval between the starts of consecutive windows
    /// @return fixed windows advancing by the slide interval
    /// @throws IllegalArgumentException when `slide` is longer than `size`
    public static Windows sliding(Duration size, Duration slide) {
        long s = positive(size, "size");
        long l = positive(slide, "slide");
        if (l > s) {
            throw new IllegalArgumentException("A slide longer than the size: " + slide + " > " + size);
        }
        return new Windows(Kind.SLIDING, s, l, false);
    }

    /// Sessions: a key's elements less than `gap` apart are in the same window, which ends `gap` after its
    /// last element. Windows that an element brings closer than `gap` merge.
    ///
    /// @param gap period of inactivity separating two sessions
    /// @return windows separated by the inactivity gap
    public static Windows session(Duration gap) {
        long g = positive(gap, "gap");
        return new Windows(Kind.SESSION, g, g, false);
    }

    /// {@return the same windows on processing time: the clock of the member that computes them}
    public Windows onProcessingTime() {
        return new Windows(kind, size, slide, true);
    }

    /// {@return the window assignment rule for each key}
    public Kind kind() {
        return kind;
    }

    /// {@return the length of a window, or the gap of a session}
    public Duration size() {
        return Duration.ofMillis(size);
    }

    /// {@return how often a window starts; the size for tumbling windows and sessions}
    public Duration slide() {
        return Duration.ofMillis(slide);
    }

    /// {@return whether the windows follow processing time rather than event time}
    public boolean isProcessingTime() {
        return processingTime;
    }

    long sizeMillis() {
        return size;
    }

    long slideMillis() {
        return slide;
    }

    private static long positive(Duration d, String what) {
        Objects.requireNonNull(d, what);
        if (d.isNegative() || d.isZero() || d.toMillis() == 0) {
            throw new IllegalArgumentException("A " + what + " of at least 1 ms: " + d);
        }
        return d.toMillis();
    }

    @Override
    public String toString() {
        String time = processingTime ? "processing time" : "event time";
        return switch (kind) {
            case TUMBLING -> "tumbling " + size() + " on " + time;
            case SLIDING -> "sliding " + size() + " every " + slide() + " on " + time;
            case SESSION -> "sessions with gap " + size() + " on " + time;
        };
    }
}
