package io.fginc.legio.api;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Validation shared by local and remote text maps. */
public final class TextEntries {
    private TextEntries() {}

    public static void batchSize(int count) {
        if (count < 0 || count > LegioMap.MAX_ENTRIES) throw new IllegalArgumentException("Too many entries");
    }

    public static void pageSize(int count) {
        if (count < 1) throw new IllegalArgumentException("Expected a positive limit");
        batchSize(count);
    }

    public static String mapName(String name) {
        if (name.isBlank() || name.startsWith("__legio")) throw new IllegalArgumentException("Invalid map name");
        return key(name);
    }

    public static String key(String key) {
        if (key.isEmpty()
                || key.equals(".")
                || key.equals("..")
                || key.codePoints().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("Invalid map name or key");
        return value(key);
    }

    public static String value(String value) {
        Objects.requireNonNull(value);
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(value))
            throw new IllegalArgumentException("Invalid Unicode");
        return value;
    }

    /** A value of {@link LegioReference}: null, or text of at most {@link LegioReference#MAX_BYTES}. */
    public static String reference(String value) {
        if (value != null && value(value).getBytes(StandardCharsets.UTF_8).length > LegioReference.MAX_BYTES)
            throw new IllegalArgumentException(
                    "A reference holds at most " + LegioReference.MAX_BYTES + " bytes of encoded text");
        return value;
    }

    /** The count that opens a round of a {@link LegioCountDownLatch}: at least 1. */
    public static int latchCount(int count) {
        if (count < 1) throw new IllegalArgumentException("A latch counts from 1 at least");
        return count;
    }

    public static long ttlMillis(Duration ttl) {
        if (ttl.isNegative()) throw new IllegalArgumentException("Negative TTL");
        return millis(ttl);
    }

    public static long idleMillis(Duration maxIdle) {
        if (maxIdle.isNegative()) throw new IllegalArgumentException("Negative max idle");
        return millis(maxIdle);
    }

    private static long millis(Duration duration) {
        return duration.isZero() ? 0 : Math.max(1, TimeUnit.MILLISECONDS.convert(duration));
    }
}
