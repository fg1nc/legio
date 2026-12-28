package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.dataset.api.DatasetOptions;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The shuffle settings: defaults, environment, limits. */
class ShuffleConfigTest {

    @Test
    void theDefaultsKeep64MiBOnTheHeapAndSpillToTheTemporaryDirectory() {
        LegioConfig config = LegioConfig.builder().build();

        assertEquals(64L << 20, config.options().get(DatasetOptions.SHUFFLE_MEMORY));
        assertNull(config.options().get(DatasetOptions.SHUFFLE_DIR));
    }

    @Test
    void theEnvironmentSetsTheMemoryWithASuffixAndTheDirectory() {
        LegioConfig config = LegioConfig.builder()
                .environment(Map.of("LEGIO_SHUFFLE_MEMORY", "256m", "LEGIO_SHUFFLE_DIR", "/var/tmp/legio"))
                .build();

        assertEquals(256L << 20, config.options().get(DatasetOptions.SHUFFLE_MEMORY));
        assertEquals(Path.of("/var/tmp/legio"), config.options().get(DatasetOptions.SHUFFLE_DIR));
    }

    @Test
    void theMemoryMustBePositive() {
        assertThrows(
                IllegalArgumentException.class, () -> LegioConfig.builder().option(DatasetOptions.SHUFFLE_MEMORY, 0L));
        assertThrows(NullPointerException.class, () -> LegioConfig.builder().option(DatasetOptions.SHUFFLE_DIR, null));
    }
}
