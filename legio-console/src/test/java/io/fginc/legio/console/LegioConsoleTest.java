package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.LoggerContext;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

/**
 * A scripted session, as {@code legio-console < commands.txt} runs it: the exact output of each
 * command, and node logs kept off the output but written to the log file.
 */
class LegioConsoleTest {

    @TempDir
    Path tmp;

    private LegioNode legio;

    @AfterEach
    void stop() {
        if (legio != null) {
            legio.shutdown();
        }
    }

    @Test
    void scriptedSessionPrintsPlainResultsAndKeepsNodeLogsInTheFile() throws IOException {
        Path logFile = tmp.resolve("logs/legio-console.log");
        ConsoleLogs logs = ConsoleLogs.install(logFile, line -> {}, false);
        List<String> screenLogs = new ArrayList<>();
        logs.setSink(line -> {
            synchronized (screenLogs) {
                screenLogs.add(line);
            }
        });
        String cluster = "console-" + UUID.randomUUID();
        try {
            legio = LegioNode.start(LegioConfig.builder()
                    .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                    .clusterName(cluster)
                    .bindAddress("127.0.0.1")
                    .persistIdentity(false)
                    .publicAddress("127.0.0.1")
                    .port(TestPorts.one())
                    .portAutoIncrement(false)
                    .multicast(false)
                    .probeInterval(Duration.ofMillis(100))
                    .probeTimeout(Duration.ofMillis(50))
                    .build());
            String script = """
                    put greetings greeting hello
                    use greetings
                    put greeting "hello big world"
                    put quoted "two  spaces"
                    put elsewhere greeting other
                    get elsewhere greeting
                    get greeting
                    get nothing
                    put a 1
                    list
                    size elsewhere
                    size
                    del a
                    del a
                    put x
                    frobnicate
                    logs
                    members
                    info
                    info --bogus
                    help
                    quit
                    get greeting
                    """;
            List<String> errors = new ArrayList<>();
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            PrintStream out = new PrintStream(bytes, true, StandardCharsets.UTF_8);
            PlainTerminal terminal =
                    new PlainTerminal(new ByteArrayInputStream(script.getBytes(StandardCharsets.UTF_8)), out, false);
            LegioConsole console =
                    new LegioConsole(legio, logs, logFile, new ConsoleOutput(terminal.sink(), errors::add, false));
            assertEquals(0, console.run(terminal));

            // \R: println ends lines with \r\n on Windows.
            List<String> lines =
                    Arrays.asList(bytes.toString(StandardCharsets.UTF_8).split("\\R", -1));
            assertEquals(
                    List.of(
                            "other",
                            "hello big world",
                            "a = 1",
                            "greeting = hello big world",
                            "quoted = two  spaces",
                            "1",
                            "3",
                            "logs off: warnings and errors shown here, all of them in " + logFile.toAbsolutePath(),
                            legio.localMember() + " (this node) data ALIVE {}"),
                    lines.subList(0, 9));
            assertEquals(3, errors.size(), errors.toString());
            assertTrue(errors.get(0).contains("usage: legio put"), errors.toString());
            assertTrue(errors.get(1).contains("unknown command: frobnicate"), errors.toString());
            assertTrue(errors.get(2).contains("unknown option --bogus"), errors.toString());
            int help = lines.indexOf("Commands:");
            assertTrue(help > 9, String.join("\n", lines));
            assertEquals(
                    legio.clusterInfo().join().toString().stripTrailing(), String.join("\n", lines.subList(9, help)));
            List<String> helpText = lines.subList(help, lines.size());
            assertTrue(helpText.stream().anyMatch(l -> l.contains("put <map> <key> <value>")), helpText.toString());
            assertTrue(helpText.contains("  Compute (map \"orders\"; tasks run on members with compute enabled)"));
            assertEquals("", helpText.getLast(), "nothing after quit");
            assertTrue(helpText.get(helpText.size() - 2).startsWith("Keys: "));
            assertTrue(console.shell().complete(List.of("list", ""), 1).contains("greetings"));

            // A script returns the status of the last non-blank line unless it explicitly quits.
            PlainTerminal missing = new PlainTerminal(
                    new ByteArrayInputStream("get greetings missing\n  \n".getBytes(StandardCharsets.UTF_8)),
                    out,
                    false);
            LegioConsole another = new LegioConsole(legio, logs, logFile, new ConsoleOutput(missing.sink(), false));
            assertEquals(1, another.run(missing));

            // If editing fails on a terminal, keep prompts and a successful interactive exit.
            bytes.reset();
            PlainTerminal fallback = new PlainTerminal(
                    new ByteArrayInputStream("use greetings\nget missing\n".getBytes(StandardCharsets.UTF_8)),
                    out,
                    true);
            assertEquals(0, another.run(fallback));
            String fallbackText = bytes.toString(StandardCharsets.UTF_8);
            assertTrue(fallbackText.startsWith("Legio node " + legio.localMember() + " in cluster '" + cluster + "'"));
            assertTrue(fallbackText.endsWith("legio> legio:greetings> legio:greetings> "), fallbackText);

            // "log" is a shared command, "log tail" one of the console.
            errors.clear();
            console.shell().execute("log tail --once");
            assertTrue(errors.toString().contains("LEGIO_TOKEN_FILE"), errors.toString());
            errors.clear();
            console.shell().execute("log verbose partition");
            assertTrue(errors.toString().contains("log <trace|debug|info|warn|error|off>"), errors.toString());
            bytes.reset();
            console.shell().execute("help log");
            String logHelp = bytes.toString(StandardCharsets.UTF_8);
            assertTrue(logHelp.contains("--for") && logHelp.contains("--once"), logHelp);

            // Node logs: none on the screen (only warnings would be), all of them in the file.
            synchronized (screenLogs) {
                assertEquals(List.of(), screenLogs);
            }
            String file = Files.readString(logFile);
            assertTrue(file.contains(" INFO  ["), file);
            assertTrue(file.contains("io.fginc.legio."), file);
            assertTrue(Arrays.stream(lines.toArray(String[]::new)).noneMatch(l -> l.contains("INFO")));

            // A warning reaches the screen in one short line; logs on shows INFO too.
            System.Logger log = System.getLogger("io.fginc.legio.console.Probe");
            log.log(System.Logger.Level.INFO, "quiet info");
            log.log(System.Logger.Level.WARNING, "loud warning");
            bytes.reset();
            console.shell().execute("logs on");
            log.log(System.Logger.Level.INFO, "live info");
            synchronized (screenLogs) {
                assertEquals(List.of("WARN  Probe: loud warning", "INFO  Probe: live info"), screenLogs);
            }
            assertTrue(bytes.toString(StandardCharsets.UTF_8).startsWith("logs on: every record shown here"));
            String all = Files.readString(logFile);
            assertTrue(all.contains("io.fginc.legio.console.Probe - quiet info"), all);
            assertTrue(all.contains("io.fginc.legio.console.Probe - live info"), all);
        } finally {
            ((LoggerContext) LoggerFactory.getILoggerFactory()).reset(); // the file closed
        }
    }
}
