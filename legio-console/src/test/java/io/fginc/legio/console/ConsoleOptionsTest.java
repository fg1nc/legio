package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConsoleOptionsTest {

    private static LegioConfig config(Map<String, String> env, String... args) {
        ConsoleOptions line = ConsoleOptions.parse(List.of(args), env);
        return line.config(line.options().environment());
    }

    @Test
    void theMembersOptionsComeBeforeTheCommand() {
        var line = ConsoleOptions.parse(List.of("--seeds=127.0.0.1", "--lite-member", "put", "m", "-k", "v"), Map.of());
        assertNull(line.web());
        assertEquals(List.of("put", "m", "-k", "v"), line.options().arguments());
        var config = line.config(line.options().environment());
        assertEquals(List.of("127.0.0.1"), config.seeds());
        assertTrue(config.liteMember());
        assertFalse(config.computeWorker());
        assertTrue(config(Map.of(), "--data").computeWorker());
        assertTrue(config(Map.of(), "--lite-member=false").computeWorker());
    }

    @Test
    void thePageHoldsNoDataUnlessAsked() {
        assertTrue(config(Map.of(), "--ui").liteMember());
        assertFalse(config(Map.of(), "--ui", "--data").liteMember());
        assertFalse(config(Map.of(), "--ui", "--lite-member=false").liteMember());
        assertFalse(config(Map.of("LEGIO_LITE_MEMBER", "false"), "--ui").liteMember());
        assertFalse(
                config(Map.of("LEGIO_LITE_MEMBER", "true"), "--ui", "--data").liteMember());
        assertEquals(
                "c", config(Map.of("LEGIO_CLUSTER_NAME", "c"), "--data", "--ui").clusterName());
    }

    @Test
    void allLaunchModesDefaultToLiteAndAllowExplicitData() {
        for (String[] args : List.of(
                new String[0],
                new String[] {"shell"},
                new String[] {"tui"},
                new String[] {"info", "--json"},
                new String[] {"--ui", "--no-browser"})) {
            assertTrue(config(Map.of(), args).liteMember());
            assertFalse(config(Map.of("LEGIO_LITE_MEMBER", "false"), args).liteMember());
            var data = new java.util.ArrayList<>(List.of("--data"));
            data.addAll(List.of(args));
            var line = ConsoleOptions.parse(data, Map.of("LEGIO_LITE_MEMBER", "true"));
            assertFalse(line.config(line.options().environment()).liteMember());
            if (line.web() == null) assertEquals(List.of(args), line.options().arguments());
        }
        assertFalse(config(Map.of(), "--lite-member=false", "tui").liteMember());
        assertTrue(config(Map.of("LEGIO_LITE_MEMBER", "false"), "--lite-member", "members")
                .liteMember());
        var line = ConsoleOptions.parse(List.of("get", "m", "--data"), Map.of());
        assertTrue(line.config(Map.of()).liteMember());
        assertEquals(List.of("get", "m", "--data"), line.options().arguments());
    }

    @Test
    void thePagesOptionsNeedThePage() {
        for (List<String> wrong : List.of(
                List.of("--ui-port=80"),
                List.of("--data=true"),
                List.of("--data", "--lite-member=false"),
                List.of("--lite-member", "--data"),
                List.of("--data", "--no-browser"),
                List.of("--ui", "members"),
                List.of("--ui", "--data", "--lite-member"),
                List.of("--ui", "--ui-port=x"))) {
            var e = assertThrows(IllegalArgumentException.class, () -> ConsoleOptions.parse(wrong, Map.of()));
            assertTrue(e.getMessage().contains("--"), e.getMessage());
        }
        // In any order.
        assertEquals(
                8099,
                ConsoleOptions.parse(List.of("--ui-port", "8099", "--ui"), Map.of())
                        .web()
                        .port());
    }

    @Test
    void theHelpNeedsNoMember() {
        String help =
                ConsoleOptions.parse(List.of("--help"), Map.of()).options().information(false);
        assertTrue(help.contains("--data"), help);
        assertTrue(help.contains("lite member by default"), help);
        assertTrue(help.contains("--ui-port=<port>"), help);
        assertTrue(help.contains("--console-log=<path>"), help);
        assertNull(ConsoleOptions.parse(List.of("help"), Map.of()).options().information(false));
    }
}
