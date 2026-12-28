package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioNode;
import io.fginc.legio.cli.LineEditor;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.terminal.Size;
import org.jline.terminal.Terminal;
import org.jline.terminal.impl.ExternalTerminal;

/**
 * The full-screen console on a resizable terminal made of two streams: keys are written to its
 * input, and the frames it draws are read back as text. What reaches the terminal's output is kept
 * too, to check the escape sequences around the screen.
 */
final class VirtualScreen implements AutoCloseable {

    static final Duration TIMEOUT = Duration.ofSeconds(30);

    private final PipedOutputStream keys = new PipedOutputStream();
    private final ByteArrayOutputStream written = new ByteArrayOutputStream();
    final Terminal terminal;
    final LineReader reader;
    final Tui tui;
    private final ExecutorService runner = Executors.newSingleThreadExecutor();
    private Future<Integer> result;

    VirtualScreen(LegioNode legio, ConsoleLogs logs, Path logFile, Path history, int columns, int rows)
            throws IOException {
        PipedInputStream in = new PipedInputStream(keys, 4096);
        OutputStream out = new OutputStream() {
            @Override
            public void write(int b) {
                synchronized (written) {
                    written.write(b);
                }
            }

            @Override
            public void write(byte[] b, int off, int len) {
                synchronized (written) {
                    written.write(b, off, len);
                }
            }
        };
        // A non-system TerminalBuilder can still open a native pseudo-terminal. Keep the
        // dimensions in memory so resizing this screen never depends on the host's ioctl.
        terminal = new ExternalTerminal("test", "xterm-256color", in, out, StandardCharsets.UTF_8);
        terminal.setSize(Size.of(columns, rows));
        // The shell's completion: its words, and the names of the embedded commands.
        LegioConsole shell = new LegioConsole(legio, logs, logFile, new ConsoleOutput(line -> {}, false));
        reader = LineReaderBuilder.builder()
                .terminal(terminal)
                .variable(LineReader.HISTORY_FILE, history)
                .completer(LineEditor.completer((words, index) -> {
                    List<String> all = new ArrayList<>(shell.shell().complete(words, index));
                    if (index == 0)
                        all.addAll(shell.shell().commandLine().getSubcommands().keySet());
                    return all;
                }))
                .build();
        tui = new Tui(
                legio,
                terminal,
                reader,
                logs,
                false,
                (client, output) -> new LegioConsole(legio, client, logs, logFile, output));
    }

    void start() {
        result = runner.submit(tui::run);
    }

    /** Types {@code text}: characters and escape sequences, as a terminal sends them. */
    void type(String text) throws IOException {
        keys.write(text.getBytes(StandardCharsets.UTF_8));
        keys.flush();
    }

    /** Escape alone: waits past the time that tells it from the start of a sequence. */
    void escape() throws IOException, InterruptedException {
        type("\033");
        Thread.sleep(400);
    }

    /** The screen as last drawn, one string per row. */
    List<String> screen() {
        TuiScreen.Frame frame = tui.frame();
        return frame == null ? List.of() : frame.text();
    }

    /** Waits until the screen matches. */
    List<String> await(String what, Predicate<List<String>> condition) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (true) {
            List<String> screen = screen();
            if (condition.test(screen)) return screen;
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + what + "; the screen:\n" + String.join("\n", screen));
            }
            Thread.sleep(50);
        }
    }

    /** Waits until some row contains {@code text}. */
    List<String> awaitText(String text) throws InterruptedException {
        return await("'" + text + "'", screen -> screen.stream().anyMatch(l -> l.contains(text)));
    }

    /** Waits for the screen to close and checks it returned 0. */
    void awaitExit() throws Exception {
        assertEquals(0, result.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
    }

    String written() {
        synchronized (written) {
            return written.toString(StandardCharsets.UTF_8);
        }
    }

    /** Waits until the console thread has written the expected escape sequence. */
    void awaitWritten(String what, String text) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!written().contains(text)) {
            if (System.nanoTime() > deadline) {
                String all = written();
                fail("timed out waiting for " + what + "; the end of the output: "
                        + all.substring(Math.max(0, all.length() - 400)).replace("\033", "\\e"));
            }
            Thread.sleep(50);
        }
    }

    @Override
    public void close() throws IOException {
        runner.shutdownNow();
        keys.close();
        terminal.close();
    }
}
