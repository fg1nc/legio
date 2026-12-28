package io.fginc.legio.stress;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Servers as processes of this computer, grouped into pretend machines ({@code LEGIO_HOST=vmN}), from
 * a {@code legio-server} distribution ({@code ./gradlew :legio-server:installDist}). For trying the
 * bench and its checks on a development machine: a machine crash kills its processes at once; the
 * network, disk and clock faults need real machines and are skipped. On Windows a process
 * cannot be asked to stop: a restart kills the server, and CPU and memory are not measured.
 */
final class LocalMachines implements Machines {
    private static final int CLUSTER_PORT = 15700, HTTP_PORT = 18000;

    private static final boolean WINDOWS = System.getProperty("os.name").startsWith("Windows");

    private final Path distribution;
    private final Path directory;
    private final int machines;
    private final int servers;
    private final int backups;
    private final Map<Node, Process> processes = new HashMap<>();
    private final List<Node> nodes = new ArrayList<>();
    private Map<String, String> environment;

    LocalMachines(Path distribution, Path directory, int machines, int servers, int backups) {
        this.distribution = distribution;
        this.directory = directory;
        this.machines = machines;
        this.servers = servers;
        this.backups = backups;
    }

    private static int port(int base, int machine, int server) {
        return base + machine * 10 + server;
    }

    @Override
    public void start(String secret, String token) throws Exception {
        Files.createDirectories(directory);
        var seeds = new ArrayList<String>();
        for (int m = 1; m <= machines; m++)
            for (int s = 1; s <= servers; s++) {
                seeds.add("127.0.0.1:" + port(CLUSTER_PORT, m, s));
                nodes.add(new Node(m, s, "http://127.0.0.1:" + port(HTTP_PORT, m, s)));
            }
        environment = new HashMap<>();
        environment.put("LEGIO_CLUSTER_NAME", "stress-local");
        environment.put(
                "LEGIO_CLUSTER_SECRET_FILE", secretFile("cluster", secret).toString());
        environment.put("LEGIO_HTTP_TOKEN_FILE", secretFile("token", token).toString());
        environment.put("LEGIO_SEEDS", String.join(",", seeds));
        environment.put("LEGIO_MULTICAST", "false");
        environment.put("LEGIO_BIND_ADDRESS", "127.0.0.1");
        environment.put("LEGIO_PUBLIC_ADDRESS", "127.0.0.1");
        environment.put("LEGIO_BACKUP_COUNT", Integer.toString(backups));
        environment.put("LEGIO_PERSISTENT_MAPS", "stress-*");
        environment.put("LEGIO_FILES_STORE", "disk");
        environment.put("LEGIO_LOG_COLOR", "never");
        environment.put("LEGIO_BANNER", "false");
        for (Node node : nodes) launch(node);
    }

    private Path secretFile(String name, String value) throws IOException {
        Path file = directory.resolve(name + ".secret");
        Files.deleteIfExists(file);
        if (WINDOWS) Files.createFile(file);
        else Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        Files.writeString(file, value);
        return file;
    }

    private void launch(Node node) throws IOException {
        Path data = directory.resolve("vm" + node.machine()).resolve("node-" + node.server());
        Files.createDirectories(data);
        var builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx512m",
                "-XX:+ExitOnOutOfMemoryError",
                "-cp",
                distribution.resolve("lib").toAbsolutePath() + "/*",
                "io.fginc.legio.server.LegioServer");
        builder.environment().putAll(environment);
        builder.environment().put("LEGIO_HOST", "vm" + node.machine());
        builder.environment().put("LEGIO_PORT", Integer.toString(port(CLUSTER_PORT, node.machine(), node.server())));
        builder.environment().put("LEGIO_HTTP_PORT", Integer.toString(port(HTTP_PORT, node.machine(), node.server())));
        builder.environment().put("LEGIO_DATA_DIR", data.toString());
        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(
                data.resolveSibling("node-" + node.server() + ".log").toFile()));
        processes.put(node, builder.start());
    }

    @Override
    public List<Node> nodes() {
        return List.copyOf(nodes);
    }

    @Override
    public int machines() {
        return machines;
    }

    @Override
    public Set<Fault.Kind> supported() {
        return Set.of(Fault.Kind.VM_CRASH, Fault.Kind.ROLLING_RESTART);
    }

    @Override
    public void crash(int machine) throws Exception {
        for (Node node : nodes)
            if (node.machine() == machine) {
                var process = processes.get(node);
                // The whole process tree: the start script runs java as a child.
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly().waitFor(30, TimeUnit.SECONDS);
            }
    }

    @Override
    public void boot(int machine) throws Exception {
        for (Node node : nodes) if (node.machine() == machine) launch(node);
    }

    @Override
    public void restart(Node node) throws Exception {
        var process = processes.get(node);
        // SIGTERM to java itself: the node hands its data over before exiting.
        process.descendants().forEach(ProcessHandle::destroy);
        process.destroy();
        if (!process.waitFor(180, TimeUnit.SECONDS)) throw new IllegalStateException(node.name() + " did not stop");
        launch(node);
    }

    @Override
    public void cut(int machine, int other) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void heal(int machine, int other) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void fillDisk(int machine) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void freeDisk(int machine) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void shiftClock(int machine, int seconds) {
        throw new UnsupportedOperationException();
    }

    @Override
    public List<Sample> sample(long second) throws Exception {
        if (WINDOWS) return List.of();
        var out = new ArrayList<Sample>();
        for (Node node : nodes) {
            var process = processes.get(node);
            if (!process.isAlive()) continue;
            var pids = new ArrayList<String>();
            pids.add(Long.toString(process.pid()));
            process.descendants().forEach(p -> pids.add(Long.toString(p.pid())));
            var ps = new ProcessBuilder("ps", "-o", "%cpu=,rss=", "-p", String.join(",", pids)).start();
            String text = new String(ps.getInputStream().readAllBytes()).strip();
            ps.waitFor(10, TimeUnit.SECONDS);
            double cpu = 0;
            long rss = 0;
            for (String line : text.split("\n")) {
                String[] fields = line.strip().split("\\s+");
                if (fields.length < 2) continue;
                cpu += Double.parseDouble(fields[0].replace(',', '.'));
                rss += Long.parseLong(fields[1]) * 1024;
            }
            out.add(new Sample(second, node.name(), cpu, rss));
        }
        return out;
    }

    @Override
    public void close() {
        for (var process : processes.values()) {
            process.descendants().forEach(ProcessHandle::destroyForcibly);
            process.destroyForcibly();
        }
        try {
            for (var process : processes.values()) process.waitFor(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
