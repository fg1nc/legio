package io.fginc.legio.compute.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.LegioConfig;
import java.time.Duration;
import java.util.Map;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

class ComputeOptionsTest {
    private static final String NAME = "LEGIO_JOB_RETENTION_MS";

    @Test
    void finishedJobsStayByDefaultAndTheEnvironmentCanBoundThem() {
        var builder = LegioConfig.builder();
        var options = ServiceLoader.load(LegioConfig.ServiceEnvironment.class).stream()
                .filter(provider -> provider.type() == ComputeOptions.class)
                .findFirst()
                .orElseThrow()
                .get();
        options.configure(builder, Map.of());
        assertEquals(Duration.ZERO, builder.option(ComputeOptions.JOB_RETENTION));
        options.configure(builder, Map.of(NAME, "604800000"));
        assertEquals(Duration.ofDays(7), builder.option(ComputeOptions.JOB_RETENTION));
        // Seconds or days given by mistake would remove the results before anyone reads them.
        for (String refused : new String[] {"7", "59999", "-1", "315360000001", "7d"}) {
            assertThrows(IllegalArgumentException.class, () -> options.configure(builder, Map.of(NAME, refused)));
        }
        assertEquals(Duration.ofDays(7), builder.option(ComputeOptions.JOB_RETENTION));
        options.configure(builder, Map.of(NAME, "0"));
        assertEquals(Duration.ZERO, builder.option(ComputeOptions.JOB_RETENTION));
    }
}
