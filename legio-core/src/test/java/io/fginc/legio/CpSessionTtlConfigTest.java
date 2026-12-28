package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CpSessionTtlConfigTest {

    @Test
    void theCpSessionTtlDefaultsTo30SecondsAndReadsTheEnvironment() {
        assertEquals(Duration.ofSeconds(30), LegioConfig.builder().build().cpSessionTtl());
        assertEquals(
                Duration.ofMillis(2500),
                LegioConfig.builder()
                        .environment(Map.of("LEGIO_CP_SESSION_TTL_MS", "2500"))
                        .build()
                        .cpSessionTtl());
        assertThrows(IllegalArgumentException.class, () -> LegioConfig.builder().cpSessionTtl(Duration.ZERO));
    }
}
