package io.fginc.legio.chaos;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.TimeUnit;

final class Cluster implements AutoCloseable {
    private static final String PROJECT = project(System.getenv("LEGIO_CHAOS_PROJECT"));

    static String project(String value) {
        if (value == null) return "legio-chaos";
        if (!value.matches("legio-ci-[0-9]+-[0-9]+")) throw new IllegalArgumentException("Invalid CI project");
        return value;
    }

    static String nodeName(int index) {
        return PROJECT + "-node-" + index;
    }

    /** Cluster secret of the nodes (compose.yaml), drawn once per run: they are on a Docker network. */
    private static final String SECRET =
            java.util.HexFormat.of().formatHex(new java.security.SecureRandom().generateSeed(24));

    private final List<String> nodes = new ArrayList<>();
    final List<String> urls = new java.util.concurrent.CopyOnWriteArrayList<>();

    private static String command(String... args) throws Exception {
        var builder = new ProcessBuilder(args);
        builder.environment().put("LEGIO_CHAOS_SECRET", SECRET);
        // Build output can exceed the pipe capacity. Only capture short query results.
        if (List.of(args).contains("up")) builder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
        Process p = builder.redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try {
            if (!p.waitFor(180, TimeUnit.SECONDS) || p.exitValue() != 0) throw new IOException(String.join(" ", args));
            return new String(p.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).trim();
        } finally {
            p.destroyForcibly();
        }
    }

    private static String compose(String... args) throws Exception {
        var cmd = new ArrayList<>(List.of("docker", "compose", "-p", PROJECT));
        cmd.addAll(List.of(args));
        return command(cmd.toArray(String[]::new));
    }

    /** Only the network fault needs elevated privileges inside the test container. */
    private static void iptables(String node, String... args) throws Exception {
        var cmd = new ArrayList<>(List.of("docker", "exec", "--user", "0:0", node, "iptables"));
        cmd.addAll(List.of(args));
        command(cmd.toArray(String[]::new));
    }

    void start() throws Exception {
        compose("up", "--build", "-d");
        for (int i = 1; i <= 5; i++) {
            String address = compose("port", "--index", "" + i, "node", "8080");
            urls.add("http://" + address);
            nodes.add(command("docker", "inspect", "-f", "{{.Id}}", nodeName(i)));
        }
    }

    private void refresh(String node) throws Exception {
        urls.set(nodes.indexOf(node), "http://" + command("docker", "port", node, "8080/tcp"));
    }

    void inject(String scenario, long seed, long millis) throws Exception {
        var order = new ArrayList<>(nodes);
        Collections.shuffle(order, new Random(seed));
        String node = order.getFirst();
        switch (scenario) {
            case "partition" -> {
                for (String a : order.subList(0, 2))
                    for (String b : order.subList(2, 5)) {
                        String ip = command(
                                "docker",
                                "inspect",
                                "-f",
                                "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                                b);
                        iptables(a, "-I", "INPUT", "-s", ip, "-j", "DROP");
                        iptables(a, "-I", "OUTPUT", "-d", ip, "-j", "DROP");
                    }
                Thread.sleep(millis);
                for (String a : order.subList(0, 2)) iptables(a, "-F");
            }
            case "pause" -> {
                command("docker", "pause", node);
                try {
                    Thread.sleep(millis);
                } finally {
                    command("docker", "unpause", node);
                }
            }
            case "clock" -> {
                command("docker", "exec", node, "sh", "-c", "echo +60 > /tmp/next && mv /tmp/next /tmp/offset");
                Thread.sleep(millis);
                command("docker", "exec", node, "sh", "-c", "echo +0 > /tmp/next && mv /tmp/next /tmp/offset");
            }
            case "restart" -> {
                for (int i = 0; i < 3; i++) {
                    command("docker", "restart", "-t", "0", node);
                    refresh(node);
                    Thread.sleep(millis / 3);
                }
            }
            case "crash" -> {
                command("docker", "kill", node);
                Thread.sleep(millis);
                command("docker", "start", node);
                refresh(node);
            }
            default -> throw new IllegalArgumentException(scenario);
        }
    }

    @Override
    public void close() {
        try {
            compose("down", "-t", "1");
        } catch (Exception e) {
            throw new IllegalStateException("docker compose -p " + PROJECT + " down", e);
        }
    }
}
