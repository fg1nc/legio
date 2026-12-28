package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.LoggerContext;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jline.terminal.Size;
import org.jline.terminal.Terminal.Signal;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

/** The full-screen console on a virtual terminal, with a node of its own. */
class TuiTest {

    @TempDir
    Path tmp;

    private LegioNode legio;
    private ConsoleLogs logs;
    private Path logFile;
    private final List<String> shellLogs = new ArrayList<>();

    @BeforeEach
    void start() {
        logFile = tmp.resolve("legio-console.log");
        logs = ConsoleLogs.install(logFile, line -> {}, false);
        logs.setSink(this::shellLog);
        legio = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName("tui-" + UUID.randomUUID())
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(freePort())
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .build());
    }

    @AfterEach
    void stop() {
        if (legio != null) legio.shutdown();
        ((LoggerContext) LoggerFactory.getILoggerFactory()).reset();
    }

    private synchronized void shellLog(String line) {
        shellLogs.add(line);
    }

    @Test
    void snapshotCountsMaterializedQueuesAndTopicsWithoutCountingCursors() {
        legio.memberQueue("unused", 2);
        legio.memberQueue("jobs", 2).offer("one");
        legio.memberQueue("jobs", 2).offer("two");
        var topic = legio.<String>memberTopic("news", 2);
        topic.publish("update");
        topic.subscribe("alice");
        topic.subscribe("bob");
        legio.memberTopic("alerts", 2).publish("warning");
        var snapshot = TuiSnapshot.collect(legio, List.of());
        assertEquals(1, snapshot.queues());
        assertEquals(2, snapshot.topics());
    }

    @Test
    void panelsCommandsKeysLogsAndResize() throws Exception {
        LineSink before = logs.sink();
        Path history = tmp.resolve(".legio_history");
        try (VirtualScreen screen = new VirtualScreen(legio, logs, logFile, history, 120, 36)) {
            screen.start();
            List<String> first = screen.awaitText(" ALIVE ");
            assertTrue(first.getFirst().contains("1 member"), first.getFirst());
            screen.awaitWritten("the alternate screen", "\033[?1049h");

            // Commands run in the Output panel; their maps and structures show in the panels.
            screen.type("put cities FR Paris\r");
            screen.type("put cities DE Berlin\r");
            screen.type("get cities FR\r");
            screen.awaitText("Paris");
            screen.type("counter add hits 5\r");
            screen.awaitText("counter hits: 5");
            screen.await("the map in the Maps panel", s -> s.stream().anyMatch(l -> l.matches(".*cities +2 .*")));
            screen.type("frobnicate\r");
            screen.awaitText("unknown command: frobnicate");

            // Tab completes from the shell's completers.
            screen.type("memb\t");
            screen.await("completion", s -> s.getLast().startsWith("legio> members "));
            screen.type("\r");
            screen.awaitText(legio.localMember() + " (this node)");

            // Ctrl-R finds the last get in the history, Enter runs it again.
            screen.type("\022get c");
            screen.await("the search", s -> s.getLast().startsWith("(reverse-i-search)'get c': get cities FR"));
            screen.type("\r");
            screen.await(
                    "the second get",
                    s -> s.stream().filter(l -> l.contains("Paris")).count() >= 2);

            // Node logs: in the Logs panel, all of them, not on the shell's screen.
            System.getLogger("io.fginc.legio.console.Probe").log(System.Logger.Level.INFO, "tui probe");
            screen.awaitText("INFO  Probe: tui probe");

            // Esc: the panels. Tab twice: Maps. Enter: its entries, a page as list shows it.
            screen.escape();
            screen.type("\t\t");
            screen.awaitText("Maps (Enter: entries)");
            screen.type("\r");
            List<String> entries = screen.awaitText("Maps > cities");
            String text = String.join("\n", entries);
            assertTrue(text.indexOf("DE = Berlin") < text.indexOf("FR = Paris"), text);
            screen.escape();
            screen.awaitText("Maps (Enter: entries)");

            // Resize: the next frame has the new size.
            screen.terminal.setSize(Size.of(90, 28));
            screen.terminal.raise(Signal.WINCH);
            List<String> resized = screen.await("the new size", s -> s.size() == 28);
            for (String line : resized) assertEquals(90, line.length(), line);

            // A history in the same file as the shell's.
            screen.type("q");
            screen.awaitExit();
            screen.awaitWritten("back to the main screen", "\033[?1049l");
        }
        assertSame(before, logs.sink());
        assertTrue(Files.readString(history).contains("put cities FR Paris"));
        synchronized (this) {
            assertTrue(shellLogs.stream().noneMatch(l -> l.contains("tui probe")), shellLogs.toString());
        }
        System.getLogger("io.fginc.legio.console.Probe").log(System.Logger.Level.WARNING, "after");
        synchronized (this) {
            assertTrue(shellLogs.contains("WARN  Probe: after"), shellLogs.toString());
        }
    }

    @Test
    void ctrlCStopsTheStreamAndLeavesTheFullScreenUsable() throws Exception {
        legio.<String>memberTopic("news", 128).publish("first message");
        try (VirtualScreen screen = new VirtualScreen(legio, logs, logFile, tmp.resolve("h"), 120, 36)) {
            screen.start();
            screen.awaitText(" ALIVE ");
            screen.type("subscribe news\r");
            screen.awaitText("first message");
            screen.type("\003");
            screen.await("prompt after Ctrl-C", rows -> rows.getLast().startsWith("legio> "));
            screen.type("quit\r");
            screen.awaitExit();
        }
    }

    @Test
    void ctrlDAndQuitLeaveTheScreen() throws Exception {
        try (VirtualScreen screen = new VirtualScreen(legio, logs, logFile, tmp.resolve("h"), 100, 30)) {
            screen.start();
            screen.awaitText(" ALIVE ");
            screen.type("\004");
            screen.awaitExit();
        }
        try (VirtualScreen screen = new VirtualScreen(legio, logs, logFile, tmp.resolve("h"), 100, 30)) {
            screen.start();
            screen.awaitText(" ALIVE ");
            screen.type("quit\r");
            screen.awaitExit();
        }
    }

    @Test
    void tuiRefusesWithoutATerminal() throws IOException {
        List<String> errors = new ArrayList<>();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PlainTerminal plain = new PlainTerminal(
                new ByteArrayInputStream("tui\n".getBytes(StandardCharsets.UTF_8)),
                new PrintStream(bytes, true, StandardCharsets.UTF_8),
                false);
        LegioConsole console =
                new LegioConsole(legio, logs, logFile, new ConsoleOutput(plain.sink(), errors::add, false));
        assertEquals(2, console.run(plain));
        assertEquals(List.of("tui: " + LegioConsole.NOT_A_TERMINAL), errors);
    }

    /** {@code legio-console tui} with redirected input: a message and status 2, before any node starts. */
    @Test
    void theLauncherRefusesWithoutATerminal() throws Exception {
        String classPath = Stream.of(System.getProperty("java.class.path"), System.getProperty("jdk.module.path"))
                .filter(p -> p != null && !p.isBlank())
                .collect(Collectors.joining(File.pathSeparator));
        Process process = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        classPath,
                        LegioConsole.class.getName(),
                        "tui")
                .directory(Files.createDirectories(tmp.resolve("launcher")).toFile())
                .redirectErrorStream(true)
                .start();
        process.getOutputStream().close();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(process.waitFor(Duration.ofSeconds(60).toSeconds(), TimeUnit.SECONDS), output);
        assertEquals(2, process.exitValue(), output);
        assertEquals("legio-console tui " + LegioConsole.NOT_A_TERMINAL, output.strip());
        assertTrue(Files.notExists(tmp.resolve("launcher/legio-console.log")), "no node, no log file");
    }

    private static int freePort() {
        while (true) {
            try (ServerSocket probe = new ServerSocket(
                    ThreadLocalRandom.current().nextInt(20_000, 32_000), 1, InetAddress.getByName("127.0.0.1"))) {
                return probe.getLocalPort();
            } catch (IOException taken) {
                // try another one
            }
        }
    }
}
