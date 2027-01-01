package io.fginc.legio.server;

import io.fginc.legio.reports.LauncherOptions;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Optional parent process for a standalone installation. Never join the cluster from here. */
final class ServerSupervisor {
    static final int RESTART = 75;
    static final int STOP = 76;
    /** The launcher of the archive with its own Java, null for a JVM started by {@code java}. */
    static final String PACKAGED = System.getProperty("jpackage.app-path");

    /** Longest wait for a server that only the console can ask to stop. */
    private static final Duration STOP_LIMIT = Duration.ofMinutes(1);

    private static final String PARENT = "LEGIO_SUPERVISOR_PID";
    private static final System.Logger LOG = System.getLogger(ServerSupervisor.class.getName());

    private ServerSupervisor() {}

    static boolean supervised() {
        return ProcessHandle.current()
                .parent()
                .map(p -> Long.toString(p.pid()).equals(System.getenv(PARENT)))
                .orElse(false);
    }

    static int run(String[] args, LauncherOptions options) throws IOException, InterruptedException {
        ServerHeap heap = ServerHeap.of(options::environment);
        // Left by a supervisor that was killed: nothing says that a server ran with it.
        heap.drop();
        String refused = null;
        int failures = 0;
        for (; ; ) {
            String trial = heap.asked();
            var builder = server(args, trial != null ? trial : heap.kept());
            builder.environment().put(ServerHeap.FILE, heap.file().toString());
            if (refused != null) builder.environment().put(ServerHeap.REFUSED, refused);
            long started = System.nanoTime();
            Process child = builder.start();
            Thread hook = new Thread(
                    () -> {
                        try {
                            stop(child);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    },
                    "legio-supervisor-stop");
            Runtime.getRuntime().addShutdownHook(hook);
            int code = child.waitFor();
            Runtime.getRuntime().removeShutdownHook(hook);
            if (code == STOP) return 0;
            if (code == RESTART) refused = null;
            else if (heap.asked() != null) {
                // Not kept by the server: it stopped before its API answered.
                heap.drop();
                if (trial != null) {
                    refused = trial;
                    failures = 0;
                    LOG.log(
                            System.Logger.Level.ERROR,
                            "Server exited with code " + code + " before it was ready with a heap of " + trial
                                    + ". Restart with the previous size");
                    continue;
                }
            }
            if (code == RESTART
                    || System.nanoTime() - started >= Duration.ofMinutes(1).toNanos()) failures = 0;
            if (code != RESTART && ++failures > 5) {
                LOG.log(System.Logger.Level.ERROR, "Too many early exits. Check server configuration and logs.");
                return code == 0 ? 1 : code;
            }
            int delay = failures == 0 ? 0 : 1 << (failures - 1);
            LOG.log(System.Logger.Level.INFO, "Server exited with code " + code + ". Restart in " + delay + "s");
            Thread.sleep(Duration.ofSeconds(delay));
        }
    }

    /**
     * Stops the server with this process, and lets it hand its data over first. On Windows, {@code destroy()}
     * ends a process at once: the server shares this console and received the same Ctrl-C, so wait for it.
     */
    static void stop(Process server) throws InterruptedException {
        if (!server.supportsNormalTermination() && server.waitFor(STOP_LIMIT.toSeconds(), TimeUnit.SECONDS)) return;
        server.destroy();
        server.waitFor();
    }

    /** The server's process, with a heap of {@code size}, or of the size its JVM chooses when null. */
    private static ProcessBuilder server(String[] args, String size) {
        var cmd = new ArrayList<String>();
        if (PACKAGED != null) cmd.add(PACKAGED);
        else {
            cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
            cmd.add("-XX:+ExitOnOutOfMemoryError");
            cmd.addAll(memoryOptions(ManagementFactory.getRuntimeMXBean().getInputArguments()));
            if (size != null) cmd.add("-Xmx" + size);
            cmd.addAll(List.of("-cp", System.getProperty("java.class.path"), LegioServer.class.getName()));
        }
        for (String arg : args) if (!arg.equals("--supervise")) cmd.add(arg);
        var builder = new ProcessBuilder(cmd).inheritIO();
        Map<String, String> env = builder.environment();
        env.put(PARENT, Long.toString(ProcessHandle.current().pid()));
        // The packaged launcher takes no JVM option on its command line.
        if (PACKAGED != null && size != null)
            env.merge("JAVA_TOOL_OPTIONS", "-Xmx" + size, (given, heap) -> given + " " + heap);
        return builder;
    }

    /**
     * The options of this JVM that size its memory, for the server to have the same. Agents, ports and
     * log files stay here: two processes cannot share them.
     */
    static List<String> memoryOptions(List<String> jvmOptions) {
        return jvmOptions.stream()
                .filter(o -> o.matches("-Xm[xsn].+|-Xss.+|-XX:(Max|Min|Initial)(RAMPercentage|HeapSize)=.+"
                        + "|-XX:Max(RAM|DirectMemorySize|MetaspaceSize)=.+|-XX:[+-]Use\\w+GC"))
                .toList();
    }
}
