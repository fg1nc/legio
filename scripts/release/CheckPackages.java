import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import javax.tools.ToolProvider;

/**
 * Checks the packages of legio-server and legio-console on the machine they were built for: two servers
 * form a cluster, then the console joins it, deploys an application and runs its task on the members.
 * The task uses modules that a reduced Java would miss.
 *
 * <p>{@code java scripts/release/CheckPackages.java <extracted packages> <legio-core jar> <version>}
 */
public final class CheckPackages {
    private static final Duration START = Duration.ofMinutes(2);
    private static final String TASK = """
            package check;

            public final class Modules implements io.fginc.legio.Mandatum<String> {
                private static final long serialVersionUID = 1L;

                @Override
                public String call(io.fginc.legio.TaskContext context) throws Exception {
                    var png = new java.io.ByteArrayOutputStream();
                    var pixels = new java.awt.image.BufferedImage(2, 2, java.awt.image.BufferedImage.TYPE_INT_RGB);
                    if (!javax.imageio.ImageIO.write(pixels, "png", png)) return "no java.desktop";
                    if (new java.sql.Timestamp(0).getTime() != 0) return "no java.sql";
                    var month = java.time.Month.AUGUST.getDisplayName(
                            java.time.format.TextStyle.FULL, java.util.Locale.FRENCH);
                    if (!month.equals("ao\\u00fbt")) return "no jdk.localedata";
                    if (!java.nio.charset.Charset.isSupported("Big5")) return "no jdk.charsets";
                    javax.script.ScriptEngineManager.class.getName();
                    java.net.http.HttpClient.newHttpClient().close();
                    if (javax.tools.ToolProvider.getSystemJavaCompiler() == null) return "no jdk.compiler";
                    return "modules-ok";
                }
            }
            """;

    private final Path work;
    private final List<Process> servers = new ArrayList<>();

    private CheckPackages(Path work) {
        this.work = work;
    }

    public static void main(String[] args) throws Exception {
        Path packages = Path.of(args[0]).toAbsolutePath();
        Path core = Path.of(args[1]).toAbsolutePath();
        String version = args[2];
        for (String program : List.of("legio-server", "legio-console")) legalFiles(packages, program);
        var check = new CheckPackages(Files.createTempDirectory("legio-packages"));
        try {
            check.run(launcher(packages, "legio-server"), launcher(packages, "legio-console"), core, version);
        } finally {
            check.stop();
        }
        System.out.println("OK");
    }

    private void run(String server, String console, Path core, String version) throws Exception {
        for (String program : List.of(server, console)) {
            String shown = output(program, "--version").strip();
            System.out.println(shown);
            require(shown.lines().findFirst().orElse("").endsWith(" " + version), "expected version " + version);
        }
        // As ./gradlew devInstall -Pnative puts them on the PATH.
        if (!server.endsWith(".exe")) {
            for (String program : List.of(server, console)) {
                Path link = work.resolve(Path.of(program).getFileName());
                Files.createSymbolicLink(link, Path.of(program));
                output(link.toString(), "--version");
            }
        }
        int[] ports = freePorts(5);
        String seeds = "--seeds=127.0.0.1:" + ports[0] + ",127.0.0.1:" + ports[1];
        for (int i = 0; i < 2; i++) {
            servers.add(start(server, work.resolve("server-" + i + ".log"), common(ports[i], seeds, "--http-port="
                    + ports[2 + i], "--banner=false", "--log-color=never")));
        }
        for (int i = 0; i < 2; i++) await(ports[2 + i]);

        Path jar = application(core);
        String[] member = common(ports[4], seeds, "--lite-member", "--console-log=" + work.resolve("console.log"));
        String members = output(console, with(member, "members"));
        System.out.print(members);
        require(members.lines().filter(line -> line.contains("ALIVE")).count() == 3, "expected three members");
        System.out.print(output(console, with(member, "apps", "deploy", jar.toString(), "check")));
        String results = output(console, with(member, "task", "check", "check.Modules", "all"));
        System.out.print(results);
        // Only the two servers execute the task.
        require(results.split("modules-ok", -1).length == 3, "expected one result per server");
    }

    private String[] common(int port, String seeds, String... more) {
        return with(
                new String[] {
                    "--cluster-name=check-packages",
                    "--bind-address=127.0.0.1",
                    "--public-address=127.0.0.1",
                    "--persist-identity=false",
                    "--port=" + port,
                    seeds
                },
                more);
    }

    private static String[] with(String[] first, String... more) {
        var all = new ArrayList<>(List.of(first));
        all.addAll(List.of(more));
        return all.toArray(String[]::new);
    }

    /** An application of one task, compiled against the core. */
    private Path application(Path core) throws IOException {
        Path source = Files.writeString(Files.createDirectories(work.resolve("check")).resolve("Modules.java"), TASK);
        int status = ToolProvider.getSystemJavaCompiler()
                .run(null, null, null, "--release", "25", "-cp", core.toString(), source.toString());
        require(status == 0, "the application does not compile");
        Path jar = work.resolve("check.jar");
        try (var out = new JarOutputStream(Files.newOutputStream(jar))) {
            out.putNextEntry(new JarEntry("check/Modules.class"));
            Files.copy(source.resolveSibling("Modules.class"), out);
        }
        return jar;
    }

    private void await(int port) throws Exception {
        var ready = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/health/ready"))
                .timeout(Duration.ofSeconds(5))
                .build();
        long deadline = System.nanoTime() + START.toNanos();
        try (var http = HttpClient.newHttpClient()) {
            while (true) {
                for (Process server : servers) require(server.isAlive(), "a server stopped");
                try {
                    if (http.send(ready, HttpResponse.BodyHandlers.discarding()).statusCode() == 200) return;
                } catch (IOException notYet) {
                    // retried below
                }
                require(System.nanoTime() < deadline, "a server is not ready");
                Thread.sleep(500);
            }
        }
    }

    private String output(String program, String... args) throws Exception {
        Path file = Files.createTempFile(work, "output", ".txt");
        Process process = start(program, file, args);
        boolean ended = process.waitFor(START.toSeconds(), TimeUnit.SECONDS);
        if (!ended) kill(process);
        String text = Files.readString(file);
        require(ended && process.exitValue() == 0, "failed: " + String.join(" ", args) + "\n" + text);
        return text;
    }

    private Process start(String program, Path output, String... args) throws IOException {
        var builder = new ProcessBuilder(with(new String[] {program}, args))
                .directory(work.toFile())
                .redirectErrorStream(true)
                .redirectOutput(output.toFile());
        // Only the Java of the package.
        builder.environment().keySet().removeIf(name -> name.startsWith("LEGIO_") || name.startsWith("JAVA_"));
        return builder.start();
    }

    private void stop() throws IOException {
        servers.forEach(CheckPackages::kill);
        for (int i = 0; i < servers.size(); i++) {
            System.out.println("--- server " + i);
            System.out.print(Files.readString(work.resolve("server-" + i + ".log")));
        }
    }

    /** On Windows, the launcher runs Java in a second process. */
    private static void kill(Process process) {
        process.descendants().forEach(ProcessHandle::destroyForcibly);
        process.destroyForcibly();
    }

    private static String launcher(Path packages, String name) {
        for (String path : List.of(
                name + "/" + name + ".exe", name + "/bin/" + name, name + ".app/Contents/MacOS/" + name)) {
            if (Files.isRegularFile(packages.resolve(path))) return packages.resolve(path).toString();
        }
        throw new IllegalStateException("no " + name + " under " + packages);
    }

    /** LICENSE and NOTICE in the directory of the program, or beside its {@code .app} on macOS. */
    private static void legalFiles(Path packages, String name) {
        Path directory = Files.isDirectory(packages.resolve(name + ".app")) ? packages : packages.resolve(name);
        for (String file : List.of("LICENSE", "NOTICE")) {
            require(Files.isRegularFile(directory.resolve(file)), "no " + file + " in the package of " + name);
        }
    }

    private static int[] freePorts(int count) throws IOException {
        var sockets = new ArrayList<ServerSocket>();
        try {
            for (int i = 0; i < count; i++) sockets.add(new ServerSocket(0));
            return sockets.stream().mapToInt(ServerSocket::getLocalPort).toArray();
        } finally {
            for (ServerSocket socket : sockets) socket.close();
        }
    }

    private static void require(boolean ok, String message) {
        if (!ok) throw new IllegalStateException(message);
    }
}
