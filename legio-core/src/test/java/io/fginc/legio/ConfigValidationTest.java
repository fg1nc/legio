package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/** Settings that cannot work, or that could be read as their opposite, are refused when the configuration is built. */
class ConfigValidationTest {

    private static final List<String> BOOLEANS = List.of(
            "LEGIO_FILES_SYNC",
            "LEGIO_PERSIST_IDENTITY",
            "LEGIO_JAVA_SERIALIZATION",
            "LEGIO_MULTICAST",
            "LEGIO_BANNER",
            "LEGIO_LITE_MEMBER",
            "LEGIO_DATASET_SPECULATION",
            "LEGIO_DATASET_ADAPTIVE");

    private static LegioConfig env(String name, String value) {
        return LegioConfig.builder().environment(Map.of(name, value)).build();
    }

    @Test
    void aBooleanVariableIsTrueOrFalseAndAnythingElseIsRefusedByName() {
        for (String name : BOOLEANS) {
            for (String value : List.of("1", "0", "yes", "no", "on", "off", "ture", "")) {
                if (value.isEmpty()) {
                    env(name, " "); // blank: unset
                    continue;
                }
                IllegalArgumentException refused =
                        assertThrows(IllegalArgumentException.class, () -> env(name, value), name + "=" + value);
                assertTrue(refused.getMessage().contains(name), refused.getMessage());
                assertTrue(refused.getMessage().contains("true or false"), refused.getMessage());
            }
        }
        assertTrue(env("LEGIO_FILES_SYNC", " TRUE ").fileStorageSync());
        assertFalse(env("LEGIO_FILES_SYNC", "False").fileStorageSync());
        assertTrue(env("LEGIO_PERSIST_IDENTITY", "true").persistIdentity());
        assertFalse(env("LEGIO_MULTICAST", "false").multicast());
    }

    @Test
    void settingsThatCannotWorkAreRefused() {
        assertAll(
                refused(
                        "callTimeout 0",
                        "callTimeout",
                        () -> LegioConfig.builder().callTimeout(Duration.ZERO).build()),
                refused(
                        "callTimeout below one millisecond",
                        "callTimeout",
                        () -> LegioConfig.builder()
                                .callTimeout(Duration.ofNanos(999_999))
                                .build()),
                refused(
                        "callTimeout -1s",
                        "callTimeout",
                        () -> LegioConfig.builder()
                                .callTimeout(Duration.ofSeconds(-1))
                                .build()),
                refused(
                        "operationTimeout -1s",
                        "operationTimeout",
                        () -> LegioConfig.builder()
                                .operationTimeout(Duration.ofSeconds(-1))
                                .build()),
                refused(
                        "operationTimeout null",
                        "operationTimeout",
                        () -> LegioConfig.builder().operationTimeout(null).build()),
                refused(
                        "joinWait -1s",
                        "joinWait",
                        () -> LegioConfig.builder()
                                .joinWait(Duration.ofSeconds(-1))
                                .build()),
                refused(
                        "tombstoneTtl -1s",
                        "tombstoneTtl",
                        () -> LegioConfig.builder()
                                .tombstoneTtl(Duration.ofSeconds(-1))
                                .build()),
                refused(
                        "tombstoneTtl null",
                        "tombstoneTtl",
                        () -> LegioConfig.builder().tombstoneTtl(null).build()),
                refused(
                        "LEGIO_MULTICAST_PORT=70000",
                        "LEGIO_MULTICAST_PORT",
                        () -> env("LEGIO_MULTICAST_PORT", "70000")),
                refused("LEGIO_MULTICAST_PORT=-1", "LEGIO_MULTICAST_PORT", () -> env("LEGIO_MULTICAST_PORT", "-1")),
                refused(
                        "LEGIO_MULTICAST_GROUP=10.0.0.1",
                        "LEGIO_MULTICAST_GROUP",
                        () -> env("LEGIO_MULTICAST_GROUP", "10.0.0.1")),
                refused(
                        "multicast(group, 0)",
                        "LEGIO_MULTICAST_PORT",
                        () -> LegioConfig.builder()
                                .multicast("239.255.76.73", 0)
                                .build()));
        assertEquals(1, LegioConfig.builder().multicast("ff15::1", 1).build().multicastPort(), "IPv6 group");
        assertEquals(
                Duration.ZERO,
                LegioConfig.builder().joinWait(Duration.ZERO).build().joinWait());
    }

    @Test
    void anInvalidNumberNamesItsVariable() {
        for (String name : List.of(
                "LEGIO_PORT",
                "LEGIO_MULTICAST_PORT",
                "LEGIO_PROBE_INTERVAL_MS",
                "LEGIO_FILES_MAX_BYTES",
                "LEGIO_DATASET_SKEW_FACTOR",
                "LEGIO_DATASET_SPECULATION_MIN_DELAY_MS")) {
            IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> env(name, "abc"));
            assertTrue(refused.getMessage().contains(name), name + ": " + refused.getMessage());
        }
    }

    private static Executable refused(String what, String named, Executable build) {
        return () -> {
            RuntimeException refused = assertThrows(RuntimeException.class, build, what + " is accepted");
            assertTrue(String.valueOf(refused.getMessage()).contains(named), what + ": " + refused.getMessage());
        };
    }
}
