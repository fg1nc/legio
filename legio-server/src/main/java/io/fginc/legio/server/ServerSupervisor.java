package io.fginc.legio.server;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Optional parent process for a standalone installation. Never join the cluster from here. */
final class ServerSupervisor {
    static final int RESTART = 75;
    static final int STOP = 76;
    private static final String PARENT = "LEGIO_SUPERVISOR_PID";
    private static final System.Logger LOG = System.getLogger(ServerSupervisor.class.getName());

    private ServerSupervisor() {}

    static boolean supervised() {
        return ProcessHandle.current()
                .parent()
                .map(p -> Long.toString(p.pid()).equals(System.getenv(PARENT)))
                .orElse(false);
    }

    static int run(String[] args) throws IOException, InterruptedException {
        var cmd = new ArrayList<String>();
        String packaged = System.getProperty("jpackage.app-path");
        if (packaged != null) cmd.add(packaged);
        else {
            cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
            cmd.addAll(List.of(
                    "-XX:+ExitOnOutOfMemoryError",
                    "-cp",
                    System.getProperty("java.class.path"),
                    LegioServer.class.getName()));
        }
        for (String arg : args) if (!arg.equals("--supervise")) cmd.add(arg);
        var builder = new ProcessBuilder(cmd).inheritIO();
        builder.environment().put(PARENT, Long.toString(ProcessHandle.current().pid()));
        int failures = 0;
        for (; ; ) {
            long started = System.nanoTime();
            Process child = builder.start();
            Thread hook = new Thread(
                    () -> {
                        child.destroy();
                        try {
                            child.waitFor();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    },
                    "legio-supervisor-stop");
            Runtime.getRuntime().addShutdownHook(hook);
            int code = child.waitFor();
            Runtime.getRuntime().removeShutdownHook(hook);
            if (code == STOP) return 0;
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
}
