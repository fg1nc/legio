package io.fginc.legio.examples;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.Topology;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * A node of a demo running in a JVM of its own, started by {@link DemoCluster#startInChildJvm}: the
 * only way, with the public API, to make a node die like a crashed machine ({@link #kill()}: no
 * hand-over, no goodbye, its sockets closed by the operating system). It runs the classes of this
 * JVM (same class path), so it can run the demo's tasks.
 *
 * <p>The child writes its member uuid to a file once its node is ready, and stops gracefully when its
 * standard input closes, so it never outlives the demo, even when the demo's JVM dies. Its logs go to
 * this JVM's standard error, at the same level.
 */
public final class ChildNode implements AutoCloseable {

    private final Process process;
    private final String uuid;
    private final int port;

    private ChildNode(Process process, String uuid, int port) {
        this.process = process;
        this.uuid = uuid;
        this.port = port;
    }

    /** Starts the child JVM and returns once its node is ready. */
    static ChildNode start(String cluster, int port, int[] ports, Topology topology, Map<String, String> environment)
            throws IOException {
        Path ready = Files.createTempFile("legio-demo-child-", ".uuid");
        Files.delete(ready); // the child creates it, complete, once its node is ready
        List<String> command = command(ChildNode.class);
        command.add(cluster);
        command.add(Integer.toString(port));
        command.add(Arrays.stream(ports).mapToObj(Integer::toString).collect(Collectors.joining(",")));
        command.add(ready.toString());
        command.add(topology.zone());
        command.add(topology.rack());
        command.add(topology.host());
        environment.forEach((name, value) -> command.add(name + "=" + value));
        Process process = new ProcessBuilder(command)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        try {
            String uuid = Await.value("the child node on port " + port + " to be ready", () -> {
                if (!process.isAlive()) {
                    throw new IllegalStateException(
                            "the child node exited with code " + process.exitValue() + " before it was ready");
                }
                return Files.exists(ready) ? read(ready) : null;
            });
            return new ChildNode(process, uuid, port);
        } catch (RuntimeException e) {
            process.destroyForcibly();
            throw e;
        } finally {
            Files.deleteIfExists(ready);
        }
    }

    /** The command that runs {@code main} in a child JVM, with the logs of this one; its arguments follow. */
    static List<String> command(Class<?> main) {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-XX:TieredStopAtLevel=1"); // starts faster; the child does little work
        command.add("-D" + Demos.LOGBACK_PROPERTY + "="
                + System.getProperty(Demos.LOGBACK_PROPERTY, Demos.LOGBACK_CONFIGURATION));
        command.add("-D" + Demos.LOGS_PROPERTY + "=" + System.getProperty(Demos.LOGS_PROPERTY, Demos.DEFAULT_LOGS));
        command.addAll(launcher(main));
        return command;
    }

    /**
     * How the child JVM finds the given main class and the demo's classes: as this JVM does. On the
     * class path (Gradle's {@code demo} task, the tests), the same class path. On the module path (an
     * IDE running a demo's {@code main}, {@code java -p ... -m io.fginc.legio.examples/...}), the same
     * module path, the same modules resolved, and this class's module as the main module: the class
     * path alone is then empty.
     */
    static List<String> launcher(Class<?> main) {
        List<String> launcher = new ArrayList<>();
        String classPath = System.getProperty("java.class.path", "");
        String modulePath = System.getProperty("jdk.module.path", "");
        Module module = main.getModule();
        if (module.isNamed() && !modulePath.isEmpty()) {
            launcher.add("--module-path");
            launcher.add(modulePath);
            String modules = ModuleLayer.boot().modules().stream()
                    .map(Module::getName)
                    .sorted()
                    .collect(Collectors.joining(","));
            launcher.add("--add-modules");
            launcher.add(modules);
            if (!classPath.isEmpty()) {
                launcher.add("-cp");
                launcher.add(classPath);
            }
            launcher.add("-m");
            launcher.add(module.getName() + "/" + main.getName());
        } else {
            launcher.add("-cp");
            launcher.add(classPath);
            launcher.add(main.getName());
        }
        return launcher;
    }

    private static String read(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8).strip();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Whether {@code member} is this child's node. */
    public boolean is(Member member) {
        return member.uuid().equals(uuid);
    }

    /** The port this child's node listens on. */
    public int port() {
        return port;
    }

    /** Kills the child JVM at once ({@code kill -9}) and waits until it is gone. */
    public void kill() throws InterruptedException {
        process.destroyForcibly();
        if (!process.waitFor(Await.TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
            throw new IllegalStateException("child node on port " + port + " still runs after kill -9");
        }
    }

    /** Asks the child to leave gracefully (closes its standard input), kills it if it does not exit in time. */
    @Override
    public void close() {
        try {
            process.getOutputStream().close();
            if (!process.waitFor(Await.TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                process.destroyForcibly();
            }
        } catch (IOException e) {
            process.destroyForcibly();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
    }

    /**
     * The child JVM: {@code <cluster> <port> <port,port,...> <ready file> <zone> <rack> <host>
     * [LEGIO_NAME=value...]}, the optional settings read as environment variables
     * ({@code LegioConfig.Builder#environment}). Starts the node, writes its
     * uuid to the ready file (atomically: the file appears complete), and leaves the cluster when
     * standard input closes.
     */
    public static void main(String[] args) throws IOException {
        int[] ports =
                Arrays.stream(args[2].split(",")).mapToInt(Integer::parseInt).toArray();
        Map<String, String> environment = new HashMap<>();
        for (String setting : Arrays.asList(args).subList(7, args.length)) {
            int equals = setting.indexOf('=');
            environment.put(setting.substring(0, equals), setting.substring(equals + 1));
        }
        LegioNode legio = LegioNode.start(DemoCluster.config(args[0], Integer.parseInt(args[1]), ports)
                .topology(new Topology(args[4], args[5], args[6]))
                .environment(environment)
                .build());
        Await.until("child node ready", legio::isReady);
        Path ready = Path.of(args[3]);
        Path partial = ready.resolveSibling(ready.getFileName() + ".tmp");
        Files.writeString(partial, legio.localMember().uuid(), StandardCharsets.UTF_8);
        Files.move(partial, ready, StandardCopyOption.ATOMIC_MOVE);
        while (System.in.read() >= 0) {
            // runs until the demo closes this child's standard input, or dies
        }
        legio.shutdown();
    }
}
