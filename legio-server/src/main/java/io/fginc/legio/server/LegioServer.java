package io.fginc.legio.server;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.jdbc.server.JdbcServer;
import io.fginc.legio.metrics.NodeMetrics;
import io.fginc.legio.reports.Banner;
import io.fginc.legio.reports.HttpLimits;
import io.fginc.legio.reports.LauncherOptions;
import io.fginc.legio.reports.UpdateCheck;
import io.fginc.legio.reports.WebTheme;
import io.fginc.legio.reports.spi.Telemetry;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.workflow.Workflows;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import javax.management.JMException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A standalone Legio node, for Docker and Kubernetes. Configured by options
 * ({@link ServerCommandLine}) or by the {@code LEGIO_*} variables of the same names
 * (see {@link io.fginc.legio.LegioConfig}), plus {@code LEGIO_HTTP_PORT} for the HTTP API: when it is not
 * set, the API takes 8080 or, if that port is in use, the next free one (several nodes can then run
 * on one machine); when it is set, that exact port or the server stops. The same port serves the
 * web console at {@code /}, unless {@code LEGIO_UI=false}.
 * An API without access control listens on 127.0.0.1, unless {@code LEGIO_HTTP_BIND_ADDRESS} says otherwise
 * (see {@link HttpAddress}). {@code LEGIO_HTTP_PROBE_PORT} serves the health probes on a port of their
 * own as well (see {@link HealthProbes}).
 * The API is served over HTTPS and asks for a token as {@link HttpSecurity#fromEnvironment} says.
 * The node publishes the API's base URL to the other members, whose consoles link to it: the bound
 * port on the member's address, or {@code LEGIO_HTTP_ADVERTISE} (a URL, or host[:port]) when the
 * node is reached through a proxy, a NAT or a Kubernetes service (see {@link AdvertisedUrl}).
 * Any {@code LEGIO_<NAME>_FILE} variable sets {@code LEGIO_<NAME>} from a file ({@link io.fginc.legio.reports.SecretFiles}),
 * for secrets mounted as files. {@code LEGIO_JMX=true} registers the node's local MXBean.
 * SIGTERM hands the node's data over to the other members before exiting. Logs go to standard
 * error through slf4j and Logback ({@code logback.xml} of this module), colored unless
 * {@code LEGIO_LOG_COLOR=never}. {@code LEGIO_EXTENSIONS} names the installed
 * {@link io.fginc.legio.server.spi.ServerExtension}s to start.
 */
public final class LegioServer {

    private static final int DEFAULT_HTTP_PORT = 8080;

    private LegioServer() {}

    public static void main(String[] args) throws Exception {
        LauncherOptions options = ServerCommandLine.read(args);
        if (options.own().contains("--supervise")) {
            System.exit(ServerSupervisor.run(args, options));
            return;
        }
        // Logback and the banner look for this property before the variable: set it before the first logger.
        if (options.given("LEGIO_LOG_COLOR")) {
            System.setProperty("LEGIO_LOG_COLOR", options.environment().get("LEGIO_LOG_COLOR"));
        }
        if (options.environment().containsKey("LEGIO_LOG_LEVEL")) LogLevels.configure(options.environment());
        Logger log = LoggerFactory.getLogger(LegioServer.class);
        Map<String, String> env;
        HttpSecurity security;
        HttpKeyLimit keys;
        JdbcSettings jdbcSettings;
        LegioConfig config;
        InetAddress address;
        String configuredPort;
        int port;
        Integer probePort;
        boolean webUi;
        WebTheme theme;
        boolean jmx;
        RecentLogs recent;
        String batchObjects;
        boolean updates;
        Optional<Telemetry> telemetry = Optional.empty();
        Extensions extensions = null;
        try {
            env = options.environment();
            recent = RecentLogs.install(
                    env.get("LEGIO_LOG_BUFFER"), env.get("LEGIO_LOG_DIR"), env.get("LEGIO_LOG_FILE_BYTES"));
            telemetry = telemetry(env, log);
            config = config(env, telemetry, List.of());
            security = HttpSecurity.fromEnvironment(env, config.tls());
            jdbcSettings = JdbcSettings.fromEnvironment(env, security);
            keys = HttpKeyLimit.fromEnvironment(env);
            HttpLimits.install(env);
            address = HttpAddress.configured(env);
            configuredPort = env.get("LEGIO_HTTP_PORT");
            port = configuredPort == null ? DEFAULT_HTTP_PORT : port("LEGIO_HTTP_PORT", configuredPort);
            probePort = HealthProbes.port(env);
            webUi = webUi(env.get("LEGIO_UI"));
            theme = WebTheme.of(env.get(WebTheme.VARIABLE));
            jmx = jmx(env.get("LEGIO_JMX"));
            batchObjects = DurableBatchesApi.objects(env);
            updates = UpdateCheck.enabled(env, false);
            // Last: a wrong setting of the server starts no extension.
            extensions = Extensions.start(env);
        } catch (RuntimeException e) {
            log.error("Not configured: {}", options.explain(e.getMessage()));
            telemetry.ifPresent(Telemetry::close);
            System.exit(1);
            return;
        }
        LegioNode legio;
        try {
            var providers = extensions;
            var metrics = telemetry;
            legio = Banner.startup(() -> ServerStartup.fields(options, env))
                    .call(() -> join(config, env, metrics, providers));
            legio.setMemberAttribute("legio.type", "Server");
            if (ServerSupervisor.supervised()) {
                legio.setMemberAttribute("legio.supervised", "true");
                String refused = System.getenv(ServerHeap.REFUSED);
                if (refused != null) {
                    log.error("The server did not start with a heap of {}. Its previous size is back.", refused);
                    legio.setMemberAttribute("legio.heap.refused", refused);
                }
                legio.setMemberAttribute(
                        "legio.heap", Long.toString(Runtime.getRuntime().maxMemory()));
            }
        } catch (LegioException e) {
            log.error("Not started: {}", options.explain(e.getMessage()), e.getCause());
            extensions.close();
            telemetry.ifPresent(Telemetry::close);
            System.exit(1);
            return;
        }
        telemetry.ifPresent(t -> t.joined(legio));
        extensions.joined(legio);
        security = extensions.protect(security);
        String advertise = env.get("LEGIO_HTTP_ADVERTISE");
        HttpApi api;
        HealthProbes probes;
        try {
            // First: an API that looks for a free port must not take this one.
            probes = probePort == null ? null : HealthProbes.start(legio, address, probePort, security);
            api = HttpApi.start(
                    legio,
                    address,
                    port,
                    configuredPort == null,
                    webUi,
                    security,
                    advertise,
                    keys,
                    config,
                    theme,
                    telemetry.orElse(HttpApi.NO_TELEMETRY),
                    recent,
                    batchObjects);
        } catch (IOException | RuntimeException | LinkageError e) {
            log.error("HTTP API not started: {}", options.explain(e.getMessage()));
            legio.shutdown();
            extensions.close();
            telemetry.ifPresent(Telemetry::close);
            System.exit(1);
            return;
        }
        JdbcServer jdbc;
        try {
            // After the API, whose administration history also holds the changes of tables.
            jdbc = jdbcSettings == null ? null : jdbcSettings.start(legio, security, extensions, api.audit());
        } catch (IOException | RuntimeException | LinkageError e) {
            log.error("JDBC not started: {}", options.explain(e.getMessage()));
            api.stop();
            legio.shutdown();
            extensions.close();
            telemetry.ifPresent(Telemetry::close);
            System.exit(1);
            return;
        }
        keepHeap(log);
        NodeMetrics.Registration registration = jmx ? registerMetrics(legio, log) : null;
        Telemetry sent = telemetry.orElse(null);
        Extensions started = extensions;
        Runtime.getRuntime()
                .addShutdownHook(new Thread(
                        () -> {
                            log.info("Stopping: handing data over to the other members");
                            if (registration != null) {
                                try {
                                    registration.close();
                                } catch (JMException e) {
                                    log.warn("Cannot unregister node metrics", e);
                                }
                            }
                            if (jdbc != null) jdbc.close();
                            api.stop();
                            if (legio.isReady()) legio.shutdown();
                            if (probes != null) probes.close();
                            started.close();
                            if (sent != null) sent.close();
                            if (recent != null) recent.stop();
                        },
                        "legio-shutdown"));
        log.info(
                "Legio server {} ready, {} API on port {}, {} {}",
                legio.localMember(),
                security.describe(),
                api.port(),
                api.published() ? "published as" : "not published to the other members:",
                api.url());
        if (probes != null) log.info("Health probes on port {}", probes.port());
        if (security.authenticator() == null) warnOpen(log, address != null, api);
        if (jdbc != null) log.info("JDBC listening on {} (TLS: {})", jdbc.address(), security.tls() != null);
        if (webUi) {
            log.info("Web console: {}", consoleUrl(security.tls() == null ? "http" : "https", api));
        }
        if (updates) UpdateCheck.start(legio.info().version(), log::info);
        System.exit(api.awaitExit());
    }

    /** An API without access control: says who reaches it and how to change that. */
    private static void warnOpen(Logger log, boolean chosen, HttpApi api) {
        if (!api.address().isLoopbackAddress()) {
            log.warn(
                    "HTTP API open without a token on {} (port {}): whoever reaches it can read and change the data."
                            + " Set LEGIO_HTTP_TOKEN, or LEGIO_HTTP_BIND_ADDRESS=127.0.0.1 to keep it on this machine",
                    api.address().isAnyLocalAddress()
                            ? "every interface"
                            : api.address().getHostAddress(),
                    api.port());
        } else if (!chosen) {
            log.info("HTTP API for this machine only, since it asks for no token. To open it to the other machines,"
                    + " set LEGIO_HTTP_TOKEN, or LEGIO_HTTP_BIND_ADDRESS=0.0.0.0 to open it without access control");
        }
    }

    private static String consoleUrl(String scheme, HttpApi api) {
        String local = api.address().isLoopbackAddress() ? "localhost" : null;
        return AdvertisedUrl.of(local, scheme, new InetSocketAddress(api.address(), api.port()), "localhost");
    }

    /** Tells the supervisor that this server works with the heap size it was given. */
    private static void keepHeap(Logger log) {
        String file = System.getenv(ServerHeap.FILE);
        if (file == null || !ServerSupervisor.supervised()) return;
        try {
            new ServerHeap(Path.of(file)).keep();
        } catch (IOException e) {
            log.warn("The heap size is not kept for the next start: {}", e.toString());
        }
    }

    private static LegioConfig config(
            Map<String, String> env, Optional<Telemetry> telemetry, List<Capability> extensionServices) {
        var builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .service(io.fginc.legio.stream.api.Streams.SERVICE)
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .environment(env);
        LegioConfig.Builder.ifSet(
                env,
                "LEGIO_COMPUTE_POLICY",
                value -> builder.option(
                        io.fginc.legio.compute.protocol.ComputeScheduling.POLICY, ComputePolicy.parse(value)));
        // Storage members need the same policy even when only a gateway accepts JDBC.
        if (LegioConfig.Builder.booleanOf(
                "LEGIO_JDBC_PERSISTENT_CATALOG", env.getOrDefault("LEGIO_JDBC_PERSISTENT_CATALOG", "false"))) {
            builder.persistentMaps(JdbcServer.CATALOG_MAP);
        }
        // A batch or a workflow can only move to another member with the registry that fixed voters keep.
        LegioConfig.Builder.ifSet(
                env, "LEGIO_CP_VOTERS", v -> builder.service(Batch.COORDINATION).service(Workflows.COORDINATION));
        extensionServices.forEach(builder::service);
        telemetry.flatMap(Telemetry::mapTracer).ifPresent(builder::mapTracer);
        return builder.build();
    }

    /** Starts the member with the services of the extensions, or without them when it cannot. */
    private static LegioNode join(
            LegioConfig own, Map<String, String> env, Optional<Telemetry> telemetry, Extensions extensions) {
        List<Capability> services = extensions.services();
        if (!services.isEmpty()) {
            try {
                return LegioNode.start(config(env, telemetry, services));
            } catch (LegioException e) {
                extensions.withoutServices(e);
            }
        }
        return LegioNode.start(own);
    }

    /** Starts the first telemetry module that has a destination. A failure costs the telemetry, never the member. */
    private static Optional<Telemetry> telemetry(Map<String, String> env, Logger log) {
        try {
            for (Telemetry.Provider provider : ServiceLoader.load(Telemetry.Provider.class)) {
                Optional<Telemetry> started = provider.start(env);
                if (started.isPresent()) return started;
            }
        } catch (RuntimeException | ServiceConfigurationError | LinkageError e) {
            log.error("Telemetry not started: {}", e.getMessage());
        }
        return Optional.empty();
    }

    private static NodeMetrics.Registration registerMetrics(LegioNode node, Logger log) {
        try {
            return new NodeMetrics(node).register();
        } catch (JMException | SecurityException e) {
            log.warn("JMX metrics unavailable", e);
            return null;
        }
    }

    /** The port in the variable {@code name}, 0 for any free one; anything else is refused with that name. */
    static int port(String name, String setting) {
        try {
            int port = Integer.parseInt(setting.strip());
            if (port >= 0 && port <= 65_535) return port;
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(name + ": expected a port from 0 to 65535, not '" + setting + "'");
    }

    /**
     * Whether {@code LEGIO_JMX} registers the local MXBean: off by default (unset or blank), otherwise
     * {@code true} or {@code false} (case ignored), anything else is refused with the variable's name.
     */
    static boolean jmx(String setting) {
        return setting != null && !setting.isBlank() && LegioConfig.Builder.booleanOf("LEGIO_JMX", setting);
    }

    /** Whether {@code LEGIO_UI} leaves the web console on: unset or {@code true}; see {@link #flag}. */
    static boolean webUi(String setting) {
        return flag("LEGIO_UI", setting);
    }

    /**
     * A boolean variable that is on by default: unset or blank is {@code true}, otherwise {@code true}
     * or {@code false} (case ignored), anything else is refused with the variable's name.
     */
    static boolean flag(String name, String setting) {
        return setting == null || setting.isBlank() || LegioConfig.Builder.booleanOf(name, setting);
    }
}
