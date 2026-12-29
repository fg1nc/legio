package io.fginc.legio.stress;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The virtual machines of {@code legio-stress/vagrant}, driven by the {@code vagrant} command from the
 * host ({@code VAGRANT_CWD} names the directory). Every action inside a machine is one word of the
 * {@code legio-stress-ctl} script installed by the provisioning, so that no shell quoting crosses
 * Windows. The address of each machine is read after it boots: Hyper-V gives addresses by DHCP, and a
 * machine may get another one after a crash.
 */
final class VagrantMachines implements Machines {
    static final int CLUSTER_PORT = 5700, HTTP_PORT = 8080;

    /** Two seconds apart. */
    private static final int LOCKED_ATTEMPTS = 30;

    private final int machines;
    private final int servers;
    private final int backups;
    private final Path directory;
    private final String[] addresses;
    private final ReentrantLock[] locks;
    private final AtomicReference<List<Node>> nodes = new AtomicReference<>(List.of());

    VagrantMachines(int machines, int servers, int backups, Path directory) {
        this.machines = machines;
        this.servers = servers;
        this.backups = backups;
        this.directory = directory;
        this.addresses = new String[machines + 1];
        this.locks = new ReentrantLock[machines + 1];
        for (int m = 1; m <= machines; m++) locks[m] = new ReentrantLock();
    }

    static String run(Duration timeout, String... command) throws IOException, InterruptedException {
        return run(timeout, Map.of(), command);
    }

    /** Runs a command, with {@code environment} added to its own, and returns its output. */
    static String run(Duration timeout, Map<String, String> environment, String... command)
            throws IOException, InterruptedException {
        var builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().putAll(environment);
        var process = builder.start();
        var output = new StringBuilder();
        var reader = Thread.ofVirtual().start(() -> {
            try {
                output.append(new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
            } catch (IOException ignored) {
                // The process was killed: its output is lost with it.
            }
        });
        try {
            if (!process.waitFor(timeout.toSeconds(), TimeUnit.SECONDS))
                throw new IOException("Timed out after " + timeout.toSeconds() + " s: " + String.join(" ", command));
            reader.join();
            if (process.exitValue() != 0)
                throw new IOException(
                        "Exit " + process.exitValue() + ": " + String.join(" ", command) + "\n" + tail(output));
            return output.toString();
        } finally {
            process.destroyForcibly();
        }
    }

    private static String tail(CharSequence text) {
        return text.length() <= 2000 ? text.toString() : "…" + text.subSequence(text.length() - 2000, text.length());
    }

    /**
     * Runs a vagrant command on a machine. Vagrant refuses a command while another one runs on the same
     * machine: those of the bench wait for each other.
     */
    private String vagrant(int machine, Duration timeout, String... args) throws IOException, InterruptedException {
        locks[machine].lockInterruptibly();
        try {
            var command = new ArrayList<String>();
            command.add("vagrant");
            command.addAll(List.of(args));
            for (int attempt = 1; ; attempt++) {
                try {
                    return run(timeout, command.toArray(String[]::new));
                } catch (IOException e) {
                    // A command given up on may live a little longer and still hold the machine.
                    if (attempt == LOCKED_ATTEMPTS || !locked(e.getMessage())) throw e;
                    Thread.sleep(2000);
                }
            }
        } finally {
            locks[machine].unlock();
        }
    }

    /** Whether vagrant refused to start because another vagrant process works on the machine. */
    static boolean locked(String output) {
        return output != null
                && output.replaceAll("\\s+", " ")
                        .contains("another process is already executing an action on the machine");
    }

    private String ctl(int machine, String... args) throws IOException, InterruptedException {
        return vagrant(
                machine,
                Duration.ofMinutes(5),
                "ssh",
                "vm" + machine,
                "-c",
                "sudo legio-stress-ctl " + String.join(" ", args));
    }

    /** The last line of the output that looks like an IPv4 address. */
    static String address(String output) {
        String found = null;
        for (String line : output.split("\\R"))
            if (line.strip().matches("[0-9]{1,3}(\\.[0-9]{1,3}){3}")) found = line.strip();
        if (found == null) throw new IllegalStateException("No address in: " + output.strip());
        return found;
    }

    private void readAddress(int machine) throws IOException, InterruptedException {
        addresses[machine] = address(ctl(machine, "address"));
        var list = new ArrayList<Node>();
        for (int m = 1; m <= machines; m++)
            for (int s = 1; s <= servers; s++)
                if (addresses[m] != null) list.add(new Node(m, s, "http://" + addresses[m] + ":" + (HTTP_PORT + s)));
        nodes.set(List.copyOf(list));
    }

    String seeds() {
        var seeds = new ArrayList<String>();
        for (int m = 1; m <= machines; m++)
            for (int s = 1; s <= servers; s++) seeds.add(addresses[m] + ":" + (CLUSTER_PORT + s));
        return String.join(",", seeds);
    }

    @Override
    public void start(String secret, String token) throws Exception {
        for (int m = 1; m <= machines; m++) readAddress(m);
        Files.createDirectories(directory);
        for (int m = 1; m <= machines; m++) {
            // Drawn for this run only; the copy on the host lives a few seconds, the one in the machine
            // is readable by the server user only.
            Path file = Files.createTempFile(directory, "cluster", ".env");
            try {
                Files.writeString(
                        file,
                        "LEGIO_STRESS_SERVERS=" + servers + "\nLEGIO_STRESS_BACKUPS=" + backups
                                + "\nLEGIO_STRESS_SEEDS=" + seeds() + "\nLEGIO_STRESS_SECRET=" + secret
                                + "\nLEGIO_STRESS_TOKEN=" + token + "\n");
                vagrant(m, Duration.ofMinutes(5), "upload", file.toString(), "/tmp/legio-stress.env", "vm" + m);
            } finally {
                Files.deleteIfExists(file);
            }
            ctl(m, "configure", "/tmp/legio-stress.env");
        }
    }

    @Override
    public List<Node> nodes() {
        return nodes.get();
    }

    @Override
    public int machines() {
        return machines;
    }

    @Override
    public Set<Fault.Kind> supported() {
        return Set.of(Fault.Kind.values());
    }

    @Override
    public void crash(int machine) throws Exception {
        if (!hyperv(System.getenv("VAGRANT_DEFAULT_PROVIDER"), System.getProperty("os.name"))) {
            // Power off, no shutdown: VirtualBox poweroff, Parallels kill.
            vagrant(machine, Duration.ofMinutes(5), "halt", "--force", "vm" + machine);
            return;
        }
        locks[machine].lockInterruptibly();
        try {
            run(Duration.ofMinutes(5), turnOff(machine).toArray(String[]::new));
        } finally {
            locks[machine].unlock();
        }
    }

    /** Whether the machines run on Hyper-V: the choice of the Vagrantfile, which takes it by default on Windows. */
    static boolean hyperv(String provider, String os) {
        return provider == null || provider.isBlank() ? os.startsWith("Windows") : provider.equals("hyperv");
    }

    /**
     * Cuts the power of a Hyper-V machine. {@code vagrant halt --force} shuts its system down there: the
     * servers would hand their data over before they stop.
     */
    static List<String> turnOff(int machine) {
        return List.of(
                "powershell",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "Stop-VM -Name legio-stress-vm" + machine + " -TurnOff -Force -ErrorAction Stop");
    }

    @Override
    public void boot(int machine) throws Exception {
        String before = addresses[machine];
        vagrant(machine, Duration.ofMinutes(15), "up", "vm" + machine, "--no-provision");
        readAddress(machine);
        if (!addresses[machine].equals(before))
            // The other machines' seeds name the new address, for their own later restarts.
            for (int m = 1; m <= machines; m++) ctl(m, "seeds", seeds());
    }

    @Override
    public void cut(int machine, int other) throws Exception {
        ctl(machine, "cut", addresses[other]);
    }

    @Override
    public void heal(int machine, int other) throws Exception {
        ctl(machine, "heal");
    }

    @Override
    public void restart(Node node) throws Exception {
        ctl(node.machine(), "restart", Integer.toString(node.server()));
    }

    @Override
    public void fillDisk(int machine) throws Exception {
        ctl(machine, "fill");
    }

    @Override
    public void freeDisk(int machine) throws Exception {
        ctl(machine, "free");
    }

    @Override
    public void shiftClock(int machine, int seconds) throws Exception {
        ctl(machine, "clock", Integer.toString(seconds));
    }

    @Override
    public List<Sample> sample(long second) throws Exception {
        var out = new ArrayList<Sample>();
        for (int m = 1; m <= machines; m++) {
            // A fault is at work on this machine: it goes first.
            if (locks[m].isLocked()) continue;
            String text;
            try {
                // Short: a machine being powered off must not hold back the others.
                text = vagrant(m, Duration.ofSeconds(30), "ssh", "vm" + m, "-c", "sudo legio-stress-ctl stats");
            } catch (IOException e) {
                continue; // A crashed machine has nothing to measure.
            }
            out.addAll(parseStats(second, m, text));
        }
        return out;
    }

    /** Lines {@code legio-2 12.34% 1.2GiB / 3.4GiB} of {@code docker stats}. */
    static List<Sample> parseStats(long second, int machine, String text) {
        var out = new ArrayList<Sample>();
        for (String line : text.split("\\R")) {
            String[] f = line.strip().split("\\s+");
            if (f.length < 3 || !f[0].matches("legio-[0-9]+") || !f[1].endsWith("%")) continue;
            double cpu = Double.parseDouble(f[1].substring(0, f[1].length() - 1));
            out.add(new Sample(second, "vm" + machine + "/" + f[0].substring(6), cpu, bytes(f[2])));
        }
        return out;
    }

    static long bytes(String text) {
        String t = text.strip();
        int split = 0;
        while (split < t.length() && (Character.isDigit(t.charAt(split)) || t.charAt(split) == '.')) split++;
        double value = Double.parseDouble(t.substring(0, split));
        long unit = switch (t.substring(split).toLowerCase(Locale.ROOT)) {
            case "b" -> 1;
            case "kib", "kb" -> 1024;
            case "mib", "mb" -> 1024L * 1024;
            case "gib", "gb" -> 1024L * 1024 * 1024;
            case "tib", "tb" -> 1024L * 1024 * 1024 * 1024;
            default -> throw new IllegalArgumentException("Unknown size " + text);
        };
        return Math.round(value * unit);
    }

    @Override
    public void close() {
        // The workflow destroys the machines (vagrant destroy -f), even after a failure.
    }
}
