package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ServerCommandLineTest {

    @Test
    void theHttpSettingsAreOptionsToo(@TempDir Path dir) throws Exception {
        Path token = Files.writeString(dir.resolve("token"), "token-0123456789abcdef\n");
        var env = ServerCommandLine.parse(
                        List.of(
                                "--http-port=8099",
                                "--http-bind-address=127.0.0.1",
                                "--http-max-key-bytes=512",
                                "--ui=false",
                                "--jmx",
                                "--http-token-file=" + token),
                        Map.of("LEGIO_HTTP_PORT", "8080"))
                .environment();
        assertEquals("8099", env.get("LEGIO_HTTP_PORT"));
        assertEquals(HttpAddress.LOOPBACK, HttpAddress.configured(env));
        assertEquals(512, HttpKeyLimit.fromEnvironment(env).bytes());
        assertEquals(380 * 1024, HttpKeyLimit.fromEnvironment(Map.of()).bytes());
        assertFalse(LegioServer.webUi(env.get("LEGIO_UI")));
        assertTrue(LegioServer.jmx(env.get("LEGIO_JMX")));
        assertNotNull(HttpSecurity.fromEnvironment(env).authenticator());
        var e = assertThrows(
                IllegalArgumentException.class, () -> ServerCommandLine.parse(List.of("--jmx", "start"), Map.of()));
        assertEquals("unexpected argument start", e.getMessage());
    }

    @Test
    void helpAndMistakesEndTheProcessBeforeAnyMemberStarts(@TempDir Path dir) throws Exception {
        assertRun(dir, 0, "--public-address=<host>", "--help");
        assertRun(dir, 2, "legio-server: unknown option --seed; did you mean --seeds", "--seed=10.0.0.5");
        // Read by the server itself, once the options are known.
        assertRun(dir, 1, "--http-port", "--http-port=99999");
        assertRun(dir, 1, "--http-max-key-bytes", "--http-max-key-bytes=0");
        assertRun(dir, 1, "--http-bind-address: cannot listen on '192.0.2.1'", "--http-bind-address=192.0.2.1");
        assertRun(dir, 1, "--port:", "--port=abc");
    }

    private static void assertRun(Path dir, int status, String expected, String... args) throws Exception {
        Path log = dir.resolve("output");
        var command = new java.util.ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                LegioServer.class.getName()));
        command.addAll(List.of(args));
        var builder = new ProcessBuilder(command)
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .redirectOutput(log.toFile());
        builder.environment().keySet().removeIf(k -> k.startsWith("LEGIO_"));
        Process process = builder.start();
        try {
            assertTrue(process.waitFor(1, TimeUnit.MINUTES), "still running");
        } finally {
            process.destroyForcibly();
        }
        String output = Files.readString(log);
        assertEquals(status, process.exitValue(), output);
        assertTrue(output.contains(expected), output);
        assertFalse(output.contains("ready,"), output);
    }
}
