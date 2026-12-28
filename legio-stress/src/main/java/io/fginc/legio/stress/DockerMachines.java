package io.fginc.legio.stress;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Servers in containers, grouped into pretend machines ({@code LEGIO_HOST=vmN}), driven by the {@code
 * docker} command: lighter than virtual machines and quick to start, for the network faults first. A
 * machine crash kills its containers at once, but the kernel and its disk cache survive, unlike a
 * power cut. No full disk: the containers share the one of the host. Addresses are fixed, so a
 * restarted container keeps its own.
 */
final class DockerMachines implements Machines {
    private static final String PREFIX = "legio-stress-", NETWORK = "legio-stress", SUBNET = "172.30.57.";
    private static final int CLUSTER_PORT = 5701, HTTP_PORT = 18000;
    private static final Duration SHORT = Duration.ofMinutes(1), LONG = Duration.ofMinutes(5);

    private final String image;
    private final Path directory;
    private final int machines;
    private final int servers;
    private final int backups;
    private final int memoryMb;
    private final boolean clockFault;
    private final int[] clockOffsets;
    private final List<Node> nodes = new ArrayList<>();

    /** {@code clockFault}: servers read the time through libfaketime, which slows each read down. */
    DockerMachines(
            String image, Path directory, int machines, int servers, int backups, int memoryMb, boolean clockFault) {
        if (machines > 9) throw new IllegalArgumentException("At most nine machines of containers");
        this.image = image;
        this.directory = directory;
        this.machines = machines;
        this.servers = servers;
        this.backups = backups;
        this.memoryMb = memoryMb;
        this.clockFault = clockFault;
        this.clockOffsets = new int[machines + 1];
        for (int m = 1; m <= machines; m++)
            for (int s = 1; s <= servers; s++)
                nodes.add(new Node(m, s, "http://127.0.0.1:" + (HTTP_PORT + m * 10 + s)));
    }

    static String container(Node node) {
        return PREFIX + node.machine() + "-" + node.server();
    }

    static String address(Node node) {
        return SUBNET + (node.machine() * 10 + node.server());
    }

    private static String docker(Duration timeout, Map<String, String> secrets, List<String> args)
            throws IOException, InterruptedException {
        var command = new ArrayList<String>();
        command.add("docker");
        command.addAll(args);
        return VagrantMachines.run(timeout, secrets, command.toArray(String[]::new));
    }

    private static String docker(Duration timeout, String... args) throws IOException, InterruptedException {
        return docker(timeout, Map.of(), List.of(args));
    }

    private List<Node> of(int machine) {
        return nodes.stream().filter(n -> n.machine() == machine).toList();
    }

    /** One command on all the containers of a machine. */
    private void all(int machine, String... command) throws IOException, InterruptedException {
        var args = new ArrayList<>(List.of(command));
        of(machine).forEach(n -> args.add(container(n)));
        docker(LONG, Map.of(), args);
    }

    /** The command that starts the container of {@code node}; the secrets come from the environment. */
    List<String> runCommand(Node node) {
        var seeds = new ArrayList<String>();
        for (Node seed : nodes) seeds.add(address(seed) + ":" + CLUSTER_PORT);
        var args = new ArrayList<>(List.of(
                "run",
                "--detach",
                "--name",
                container(node),
                "--network",
                NETWORK,
                "--ip",
                address(node),
                "--publish",
                "127.0.0.1:" + (HTTP_PORT + node.machine() * 10 + node.server()) + ":8080",
                "--memory",
                memoryMb + "m",
                // For iptables, run as root by `docker exec` only.
                "--cap-add",
                "NET_ADMIN",
                "--env",
                "LEGIO_CLUSTER_SECRET",
                "--env",
                "LEGIO_HTTP_TOKEN"));
        var environment = new HashMap<String, String>();
        environment.put("LEGIO_CLUSTER_NAME", "stress-docker");
        environment.put("LEGIO_SEEDS", String.join(",", seeds));
        environment.put("LEGIO_MULTICAST", "false");
        environment.put("LEGIO_PUBLIC_ADDRESS", address(node));
        environment.put("LEGIO_PORT", Integer.toString(CLUSTER_PORT));
        environment.put("LEGIO_HTTP_PORT", "8080");
        environment.put("LEGIO_HOST", "vm" + node.machine());
        environment.put("LEGIO_BACKUP_COUNT", Integer.toString(backups));
        environment.put("LEGIO_DATA_DIR", "/data");
        environment.put("LEGIO_PERSISTENT_MAPS", "stress-*");
        environment.put("LEGIO_FILES_STORE", "disk");
        environment.put("LEGIO_BANNER", "false");
        if (clockFault) {
            environment.put("LD_PRELOAD", "/opt/faketime.so");
            environment.put("FAKETIME_DONT_FAKE_MONOTONIC", "1");
            // Reads the offset again every second: at every read of the time, a server does almost nothing else.
            environment.put("FAKETIME_CACHE_DURATION", "1");
            environment.put("FAKETIME_TIMESTAMP_FILE", "/tmp/offset");
        }
        environment.forEach((name, value) -> {
            args.add("--env");
            args.add(name + "=" + value);
        });
        args.add(image);
        return args;
    }

    @Override
    public void start(String secret, String token) throws Exception {
        remove(); // What an interrupted run may have left.
        docker(SHORT, "network", "create", "--subnet", SUBNET + "0/24", NETWORK);
        var secrets = Map.of("LEGIO_CLUSTER_SECRET", secret, "LEGIO_HTTP_TOKEN", token);
        for (Node node : nodes) docker(LONG, secrets, runCommand(node));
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
        var kinds = java.util.EnumSet.allOf(Fault.Kind.class);
        kinds.remove(Fault.Kind.DISK_FULL);
        if (!clockFault) kinds.remove(Fault.Kind.CLOCK_SKEW);
        return kinds;
    }

    @Override
    public void crash(int machine) throws Exception {
        all(machine, "kill");
    }

    @Override
    public void boot(int machine) throws Exception {
        all(machine, "start");
    }

    /** The rules that drop all traffic with the servers of {@code others}, both ways. */
    static String cutScript(List<Node> others) {
        var rules = new ArrayList<String>();
        for (Node other : others) {
            rules.add("iptables -A INPUT -s " + address(other) + " -j DROP");
            rules.add("iptables -A OUTPUT -d " + address(other) + " -j DROP");
        }
        return String.join(" && ", rules);
    }

    private void iptables(int machine, String script) throws Exception {
        for (Node node : of(machine)) docker(SHORT, "exec", "--user", "0", container(node), "sh", "-c", script);
    }

    @Override
    public void cut(int machine, int other) throws Exception {
        iptables(machine, cutScript(of(other)));
    }

    @Override
    public void heal(int machine, int other) throws Exception {
        iptables(machine, "iptables -F INPUT && iptables -F OUTPUT");
    }

    @Override
    public void restart(Node node) throws Exception {
        // SIGTERM, then the time to hand its partitions over.
        docker(LONG, "stop", "--time", "120", container(node));
        docker(SHORT, "start", container(node));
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
    public void shiftClock(int machine, int seconds) throws Exception {
        clockOffsets[machine] += seconds;
        String script = String.format("echo %+d > /tmp/offset", clockOffsets[machine]);
        for (Node node : of(machine)) docker(SHORT, "exec", container(node), "sh", "-c", script);
    }

    @Override
    public List<Sample> sample(long second) throws Exception {
        return parseStats(
                second, docker(SHORT, "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}} {{.MemUsage}}"));
    }

    /** Lines {@code legio-stress-1-2 12.34% 512MiB / 768MiB}; the other containers of the host are left out. */
    static List<Sample> parseStats(long second, String text) {
        var out = new ArrayList<Sample>();
        for (String line : text.split("\\R")) {
            String[] f = line.strip().split("\\s+");
            if (f.length < 3 || !f[0].matches(PREFIX + "[0-9]-[0-9]") || !f[1].endsWith("%")) continue;
            String[] id = f[0].substring(PREFIX.length()).split("-");
            double cpu = Double.parseDouble(f[1].substring(0, f[1].length() - 1));
            out.add(new Sample(second, "vm" + id[0] + "/" + id[1], cpu, VagrantMachines.bytes(f[2])));
        }
        return out;
    }

    private void remove() throws IOException, InterruptedException {
        String left = docker(SHORT, "ps", "--all", "--quiet", "--filter", "name=^/?" + PREFIX + "[0-9]-[0-9]$");
        var ids = left.lines()
                .map(String::strip)
                .filter(l -> l.matches("[0-9a-f]+"))
                .toList();
        if (!ids.isEmpty()) {
            var args = new ArrayList<>(List.of("rm", "--force", "--volumes"));
            args.addAll(ids);
            docker(LONG, Map.of(), args);
        }
        if (docker(SHORT, "network", "ls", "--format", "{{.Name}}")
                .lines()
                .anyMatch(l -> l.strip().equals(NETWORK))) docker(SHORT, "network", "rm", NETWORK);
    }

    @Override
    public void close() {
        try {
            Files.createDirectories(directory);
            for (Node node : nodes) {
                try {
                    Files.writeString(
                            directory.resolve(container(node) + ".log"),
                            docker(SHORT, "logs", container(node)),
                            StandardCharsets.UTF_8);
                } catch (IOException e) {
                    Bench.log("no log of " + container(node) + ": " + e.getMessage());
                }
            }
            remove();
        } catch (IOException e) {
            Bench.log("containers not removed: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
