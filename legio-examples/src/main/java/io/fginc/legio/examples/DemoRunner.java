package io.fginc.legio.examples;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** One child JVM at a time. Only its demo output is published, never the nodes' stderr. */
final class DemoRunner implements AutoCloseable {
    private static final int OUTPUT_LIMIT = 256 * 1024;

    record Snapshot(long run, String id, String state, long elapsed, List<String> lines) {}

    private final Duration limit;
    private Process child;
    private long run;
    private String id = "";
    private String state = "idle";
    private long started;
    private long elapsed;
    private final List<String> lines = new ArrayList<>();
    private int chars;
    private boolean skipped;
    private boolean closed;

    DemoRunner(Duration limit) {
        this.limit = limit;
    }

    synchronized Snapshot snapshot() {
        return new Snapshot(
                run,
                id,
                child != null && !state.equals("running") ? "stopping" : state,
                child == null ? elapsed : elapsedMillis(),
                List.copyOf(lines));
    }

    private long elapsedMillis() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    }

    synchronized boolean start(Demo demo) throws IOException {
        if (closed || child != null) {
            return false;
        }
        var command = new ArrayList<String>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-D" + Demos.LOGBACK_PROPERTY + "=" + Demos.LOGBACK_CONFIGURATION);
        command.addAll(ChildNode.launcher(Demos.class));
        command.add(demo.name());
        // The gallery already provides a link in the user's browser.
        if (demo.name().equals("rostra")) command.add("--no-browser");
        var builder = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.environment().put("LEGIO_LOG_COLOR", "never");
        child = builder.start();
        run++;
        id = demo.name();
        started = System.nanoTime();
        state = "running";
        lines.clear();
        chars = 0;
        skipped = false;
        Process process = child;
        Thread.startVirtualThread(() -> supervise(process));
        return true;
    }

    private void supervise(Process process) {
        Thread reader = Thread.startVirtualThread(() -> read(process));
        try {
            // Leave time to interact with the chat across several browser tabs.
            Duration timeout = id.equals("rostra") ? limit.multipliedBy(15) : limit;
            if (!process.waitFor(timeout)) {
                synchronized (this) {
                    terminate("timeout");
                }
                process.waitFor();
            }
            reader.join();
            synchronized (this) {
                if (state.equals("running")) {
                    state = process.exitValue() != 0 ? "failed" : skipped ? "skipped" : "passed";
                }
                elapsed = elapsedMillis();
                child = null;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            close();
        }
    }

    private void read(Process process) {
        try (var output = process.inputReader(StandardCharsets.UTF_8)) {
            String line;
            while ((line = output.readLine()) != null) {
                append(line);
            }
        } catch (IOException e) {
            // Destroying the process may close its output pipe while this thread is reading.
            synchronized (this) {
                if (state.equals("running")) {
                    terminate("failed");
                }
            }
        }
    }

    private synchronized void append(String line) {
        if (line.startsWith("ERROR Démo ignorée")) {
            skipped = true;
        }
        if (chars < OUTPUT_LIMIT) {
            chars += line.length() + 1;
            lines.add(chars < OUTPUT_LIMIT ? line : "… sortie tronquée");
        }
    }

    /** A stale browser tab must never stop a subsequent run. */
    synchronized boolean stop(long number) {
        if (run != number || child == null || !state.equals("running")) {
            return false;
        }
        terminate("stopped");
        return true;
    }

    private void terminate(String reason) {
        if (child == null || !state.equals("running")) {
            return;
        }
        state = reason;
        // Take the snapshot before killing the parent or the OS may already have reparented them.
        var descendants = child.descendants().toList();
        child.destroyForcibly();
        descendants.forEach(ProcessHandle::destroyForcibly);
    }

    @Override
    public synchronized void close() {
        closed = true;
        terminate("stopped");
    }
}
