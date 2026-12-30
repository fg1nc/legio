package io.fginc.legio.metrics.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class JvmSamplerTest {
    private long nanos = Duration.ofHours(1).toNanos();
    private long cpuNanos;
    private int readings;
    private final JvmSampler sampler = new JvmSampler(() -> nanos, () -> {
        readings++;
        return new JvmReading(nanos / 1_000_000, cpuNanos, 4, 100, 200, 0, 7, 0, 0);
    });

    /** Lets time pass with this share of the four processors busy. */
    private void pass(Duration time, double busy) {
        nanos += time.toNanos();
        cpuNanos += (long) (time.toNanos() * busy * 4);
    }

    @Test
    void theFirstReadingHasNoPercentage() {
        var first = sampler.sample("a", 1);
        assertEquals(-1, first.cpuPercent());
        assertEquals(100, first.heapUsed());
        assertEquals(0, first.directBytes(), "a measured zero");
        pass(Duration.ofSeconds(2), 0.5);
        assertEquals(50, sampler.sample("a", 1).cpuPercent());
    }

    @Test
    void aReadingServesForOneSecond() {
        var first = sampler.sample("a", 1);
        pass(Duration.ofMillis(999), 1);
        assertSame(first, sampler.sample("a", 1));
        assertEquals(1, readings);
        pass(Duration.ofMillis(1), 1);
        assertNotSame(first, sampler.sample("a", 1));
        assertEquals(2, readings);
    }

    @Test
    void aGapOfMoreThanTenSecondsHasNoPercentage() {
        sampler.sample("a", 1);
        pass(Duration.ofSeconds(10), 0.25);
        assertEquals(25, sampler.sample("a", 1).cpuPercent());
        pass(Duration.ofSeconds(10).plusNanos(1), 0.25);
        assertEquals(-1, sampler.sample("a", 1).cpuPercent());
        pass(Duration.ofSeconds(2), 0.75);
        assertEquals(75, sampler.sample("a", 1).cpuPercent());
    }

    @Test
    void anotherGenerationStartsOver() {
        sampler.sample("a", 1);
        pass(Duration.ofMillis(100), 1);
        var restarted = sampler.sample("a", 2);
        assertEquals(2, restarted.generation());
        assertEquals(-1, restarted.cpuPercent());
    }

    @Test
    void whatTheJvmCannotMeasureStaysNegative() {
        var unsupported =
                new JvmSampler(() -> nanos, () -> new JvmReading(5, -1, 4, 100, Long.MAX_VALUE, -1, 7, -1, -1));
        unsupported.sample("a", 1);
        nanos += Duration.ofSeconds(2).toNanos();
        var info = unsupported.sample("a", 1);
        assertEquals(-1, info.cpuPercent());
        assertEquals(Long.MAX_VALUE, info.heapMax());
        assertEquals(-1, info.directBytes());
        assertEquals(-1, info.collections());
        assertEquals(-1, info.collectionMs());
    }
}
