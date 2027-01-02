package io.fginc.legio.server;

import io.fginc.legio.reports.Banner;
import io.fginc.legio.reports.HttpLimits;
import io.fginc.legio.reports.LauncherOptions;
import io.fginc.legio.reports.LauncherOptions.Launcher;
import io.fginc.legio.reports.Setting;
import io.fginc.legio.reports.WebTheme;
import java.io.Console;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The options of {@code legio-server}: those of any member, and those of the HTTP API. The only class
 * of the server that writes to the standard streams, before any node or log exists.
 */
final class ServerCommandLine {
    private static final String PROGRAM = "legio-server";
    private static final String JDBC = "JDBC via Apache Avatica";
    private static final String HTTP = "HTTP API and web console";
    /** Exit status of a wrong command line, as the other launchers. */
    private static final int USAGE = 2;

    /** The settings that only the server reads. */
    static final List<Setting> SERVER_SETTINGS = List.of(
            Setting.own("--supervise", null, HTTP, "Run a separate watchdog for crashes and maintenance restarts"),
            Setting.text(
                    "COMPUTE_POLICY",
                    "<policy>",
                    "Compute",
                    "Grants per boost followed by ;application:priority:slots:member[,member] groups"),
            Setting.text("LOG_LEVEL", "<level>", HTTP, "TRACE, DEBUG, INFO (default), WARN, ERROR or OFF"),
            Setting.text("HTTP_PORT", "<port>", HTTP, "Exact port of the API (default: 8080, or the next free one)")
                    .shown(),
            Setting.text(
                            "HTTP_BIND_ADDRESS",
                            "<address>",
                            HTTP,
                            "Address to listen on (default: 127.0.0.1 without token nor extension that signs in, else every"
                                    + " interface)")
                    .shown(),
            Setting.text(
                    "HTTP_PROBE_PORT",
                    "<port>",
                    HTTP,
                    "Another port, in plain HTTP, for the /health probes alone (default: none)"),
            Setting.bool("UI", HTTP, "Serve the web console (default: true)").shown(),
            Setting.choice(
                    "UI_THEME", WebTheme.choices(), HTTP, "Colors and fonts of the web console (default: neutre)"),
            Setting.secret("HTTP_TOKEN", HTTP, "operator token, 16 characters or more")
                    .shown(),
            Setting.secret("HTTP_CLIENTS", HTTP, "clients, one name:token:read=map,rw=other per line"),
            Setting.bool("HTTP_TLS", HTTP, "Serve HTTPS (default: true with --tls-keystore)"),
            Setting.text("HTTP_TLS_KEYSTORE", "<path>", HTTP, "PKCS12 store for HTTPS (default: the member's)"),
            Setting.secret("HTTP_TLS_KEYSTORE_PASSWORD", HTTP, "password of that store"),
            Setting.text(
                    "HTTP_TLS_CERTIFICATE", "<path>", HTTP, "PEM certificate chain for HTTPS, instead of that store"),
            Setting.text("HTTP_TLS_PRIVATE_KEY", "<path>", HTTP, "PEM private key of that certificate"),
            Setting.text(
                    "HTTP_ADVERTISE",
                    "<url|host[:port]>",
                    HTTP,
                    "Address of the console given to the other members (default: the announced one)"),
            Setting.text(
                    "HTTP_ALLOWED_HOSTS",
                    "<host,...>",
                    HTTP,
                    "Without token, host names accepted besides the server's own, * for any"),
            Setting.text(
                    "HTTP_MAX_CONNECTIONS",
                    "<n>",
                    HTTP,
                    "Open connections the API accepts (default: " + HttpLimits.DEFAULT_MAX_CONNECTIONS + ")"),
            Setting.text(
                    "HTTP_MAX_KEY_BYTES",
                    "<n>",
                    HTTP,
                    "Maximum UTF-8 bytes per decoded map key in a path (default: " + HttpKeyLimit.DEFAULT_BYTES + ")"),
            Setting.text(
                    "HTTP_REQUEST_TIMEOUT",
                    "<seconds>",
                    HTTP,
                    "Time a request, upload included, has to arrive (default: " + HttpLimits.DEFAULT_REQUEST_TIMEOUT
                            + ")"),
            Setting.text(
                    "BATCH_OBJECTS",
                    "<prefix>",
                    HTTP,
                    "Persistent maps keeping the code and copies of durable batches (default: "
                            + DurableBatchesApi.DEFAULT_OBJECTS + ")"),
            Setting.text("EXTENSIONS", "<name,...>", HTTP, "Installed extensions to start, by name (default: none)"),
            Setting.bool("JMX", HTTP, "Register the local MXBean (default: false)"),
            Setting.bool("JDBC", JDBC, "Serve JDBC using the HTTP API's TLS settings (default: false)")
                    .shown(),
            Setting.text("JDBC_BIND_ADDRESS", "<host>", JDBC, "Address to bind (default: 127.0.0.1)"),
            Setting.text("JDBC_PORT", "<port>", JDBC, "Exact JDBC port (default: 8765, 0 allocates a port)"),
            Setting.text("JDBC_TABLES", "<maps>", JDBC, "Local anonymous SQL maps, comma-separated (default: none)"),
            Setting.secret("JDBC_READERS", JDBC, "one user:password:map,other[:write=map[:destroy=map]] per line"),
            Setting.text(
                    "JDBC_WRITABLE_TABLES",
                    "<maps>",
                    JDBC,
                    "Local managed tables for CREATE, additive ALTER and single-key writes (default: none)"),
            Setting.text(
                    "JDBC_DESTRUCTIVE_TABLES",
                    "<maps>",
                    JDBC,
                    "Writable tables also accepting DROP and TRUNCATE (default: none)"),
            Setting.bool(
                    "JDBC_DISCOVER",
                    JDBC,
                    "Discover compatible Row maps within grants (all when no local list, default: false)"),
            Setting.bool(
                    "JDBC_PERSISTENT_CATALOG",
                    JDBC,
                    "Keep SQL definitions on disk, separate from table data (default: false)"),
            Setting.text("JDBC_MAX_ROWS", "<rows>", JDBC, "Maximum rows per query (default: 100000)"),
            Setting.text("LOG_DIR", "<directory>", Setting.OUTPUT, "Local log directory (default: disabled)"),
            Setting.text("LOG_FILE_BYTES", "<bytes>", Setting.OUTPUT, "Combined log files budget (default: 104857600)"),
            Setting.bool(
                    "LOG_OPERATIONS",
                    Setting.OUTPUT,
                    "Log HTTP and JDBC data and compute requests at INFO (default: false)"),
            Setting.text("LOG_BUFFER", "<bytes>", Setting.OUTPUT, "Recent log bytes (default: 5242880, 0 disables)"),
            Setting.choice(
                    "LOG_COLOR",
                    "auto|always|never",
                    Setting.OUTPUT,
                    "Colors of the logs and of the banner (default: logs colored, banner on a terminal only)"),
            Setting.bool(
                    "UPDATE_CHECK",
                    Setting.OUTPUT,
                    "Log that a new version is out, asking maven.getlegio.dev at start (default: false)"));

    static final Launcher LAUNCHER = new Launcher(
            PROGRAM,
            "A member of a Legio cluster, with its HTTP API and its web console.",
            List.of("[options]"),
            Stream.concat(Setting.MEMBER.stream(), SERVER_SETTINGS.stream()).toList(),
            List.of(
                    "--cluster-name=demo --http-port=8080",
                    "--seeds=10.8.0.11 --public-address=10.8.0.13 --cluster-secret-file=cluster.secret"));

    private ServerCommandLine() {}

    /**
     * The options of this process. {@code --help}, {@code --version} and a wrong command line end it
     * here, with status 0 or 2.
     */
    static LauncherOptions read(String[] args) {
        LauncherOptions options;
        try {
            options = parse(List.of(args), System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println(PROGRAM + ": " + e.getMessage());
            System.err.println("Run '" + PROGRAM + " --help' for the options.");
            System.exit(USAGE);
            throw e;
        }
        Console console = System.console();
        String information = Banner.startup(() -> ServerStartup.fields(options, options.environment()))
                .call(() -> options.information(console != null && console.isTerminal()));
        if (information != null) {
            System.out.print(information);
            System.out.flush();
            System.exit(0);
        }
        return options;
    }

    static LauncherOptions parse(List<String> args, Map<String, String> env) {
        LauncherOptions options = LauncherOptions.parse(LAUNCHER, args, env);
        LogLevels.initial(options.environment());
        if (!options.arguments().isEmpty()) {
            throw new IllegalArgumentException(
                    "unexpected argument " + options.arguments().getFirst());
        }
        return options;
    }
}
