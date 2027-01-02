package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class LogLevelsTest {
    @Test
    void commandLineOverridesOperationLogging() {
        var env = Map.of("LEGIO_LOG_OPERATIONS", "false");
        var enabled = ServerCommandLine.parse(List.of("--log-operations"), env).environment();
        assertEquals(true, HttpSecurity.fromEnvironment(enabled).logOperations());
        var disabled = ServerCommandLine.parse(List.of("--log-operations=false"), enabled)
                .environment();
        assertEquals(false, HttpSecurity.fromEnvironment(disabled).logOperations());
    }

    @Test
    void startup() {
        assertEquals(Level.INFO, LogLevels.initial(Map.of()));
        var env = Map.of("LEGIO_LOG_LEVEL", "warn");
        assertEquals(Level.WARN, LogLevels.initial(env));
        assertEquals(
                Level.DEBUG,
                LogLevels.initial(ServerCommandLine.parse(List.of("--log-level", "debug"), env)
                        .environment()));
        assertThrows(
                IllegalArgumentException.class,
                () -> ServerCommandLine.parse(List.of(), Map.of("LEGIO_LOG_LEVEL", "oops")));
        assertThrows(IllegalArgumentException.class, () -> ServerCommandLine.parse(List.of("--log-level=oops"), env));
    }

    @Test
    void expiryResetAndShutdownRestoreInheritance() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger("io.fginc.legio.internal.partition");
        Level original = logger.getLevel();
        try (var levels = new LogLevels()) {
            levels.change("partition", "debug", 1);
            assertEquals(Level.DEBUG, logger.getLevel());
            long end = System.nanoTime() + 5_000_000_000L;
            while (logger.getLevel() != original && System.nanoTime() < end) Thread.sleep(20);
            assertEquals(original, logger.getLevel());
            levels.change("partition", "off", 600);
            levels.change("partition", "trace", 600);
            levels.reset();
            assertEquals(original, logger.getLevel());
            levels.change("partition", "debug", 600);
        }
        assertEquals(original, logger.getLevel());
    }
}
