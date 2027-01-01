package io.fginc.legio.server;

import static io.fginc.legio.server.Http.decode;
import static io.fginc.legio.server.Http.queryParameter;
import static io.fginc.legio.server.Http.send;

import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapStats;
import io.fginc.legio.Member;
import io.fginc.legio.TlsStatus;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.protocol.ObservationWire;
import io.fginc.legio.metrics.NodeMetrics;
import io.fginc.legio.reports.ComputeReport;
import io.fginc.legio.reports.DurableReport;
import io.fginc.legio.reports.HttpLimits;
import io.fginc.legio.reports.IncidentHistory;
import io.fginc.legio.reports.Json;
import io.fginc.legio.reports.JvmReport;
import io.fginc.legio.reports.MapReports;
import io.fginc.legio.reports.NetworkProbe;
import io.fginc.legio.reports.Observatory;
import io.fginc.legio.reports.ObservatoryViews;
import io.fginc.legio.reports.Reports;
import io.fginc.legio.reports.SupportBundle;
import io.fginc.legio.reports.TrafficReport;
import io.fginc.legio.reports.WebTheme;
import io.fginc.legio.reports.WorkflowReport;
import io.fginc.legio.reports.spi.Telemetry;
import java.io.IOException;
import java.net.BindException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Small HTTP API of a server node, text except {@code /info}:
 * <ul>
 *   <li>{@code GET /health/live}: 200 while the process runs</li>
 *   <li>{@code GET /health/ready}: 200 once the node is part of a cluster, 503 before</li>
 *   <li>{@code GET /metrics}: local Prometheus gauges; operator, or a client with the {@code metrics} right.
 *       The headers {@value #MEMBER}, {@value #GENERATION} and {@value #SAMPLED_AT} name the process that
 *       answered and the time of the sample</li>
 *   <li>{@code GET /members}: one member per line, sorted by address</li>
 *   <li>{@code GET /info}: the cluster state ({@link LegioNode#clusterInfo()}) as JSON; {@code ?format=text}
 *       gives the aligned text table instead. A page that polls it adds {@code ?shared=true}: see
 *       {@link SharedClusterInfo} and {@link Reports#polledInfo}</li>
 *   <li>{@code GET /maps/{map}}: every {@code key=value} of a map of strings</li>
 *   <li>{@code GET|PUT|DELETE /maps/{map}/{key}}: read, write (body = value, at most 1 MiB), remove
 *       one entry; {@code PUT ...?ttl=30} makes the entry expire after 30 seconds ({@code 0}: never)</li>
 *   <li>{@code GET /stats/{map}}: the map's figures summed over the cluster, one {@code name=value}
 *       per line; {@code ?local} for this node's only</li>
 *   <li>{@code POST /api/network?peers=id1,id2}: one round of direct membership pings
 *       to the listed remote members ({@link NetworkProbe})</li>
 *   <li>{@code GET /api/maps...}: maps, their figures and entries as JSON, read-only ({@link MapsApi})</li>
 *   <li>{@code GET|PUT|DELETE /v1/maps/{name}/entries/{key}}: UTF-8 client protocol ({@link ClientApi})</li>
 *   <li>{@code GET /api/files...}: file trees, directory listings and downloads, read-only ({@link FilesApi})</li>
 *   <li>{@code GET /applications}, {@code DELETE /applications/{id}}: the deployed applications, listed
 *       or undeployed ({@link ApplicationsApi}); operator only</li>
 *   <li>{@code GET /api/datasets/jobs}: the dataset jobs, their stages and progress, as JSON
 *       ({@link DatasetsApi}); operator only</li>
 *   <li>{@code GET /}: the web console ({@link WebUi}), unless turned off</li>
 * </ul>
 *
 * {@link LegioServer} starts it on every server node; a demo or a local tool serves the same API and
 * console for its own node on the loopback interface:
 *
 * <pre>{@code
 * try (HttpApi api = HttpApi.local(legio)) {   // http://127.0.0.1:<api.port()>/
 *     ...
 * }
 * }</pre>
 *
 * <p>Served over HTTPS and behind an authenticator as {@link HttpSecurity} says; the health
 * endpoints stay open in every case, for the container probes. Without a token, the
 * {@link BrowserGuard} refuses other sites' requests, and the administration writes (cluster state
 * and attributes, persistence, undeploy) answer only the loopback interface; deploying or running
 * code ({@code /compute/}) always needs the operator token.
 *
 * <p>{@link HttpAddress} says where it listens: without an authenticator, on this machine only.
 *
 * <p>Once bound, the API publishes its base URL to the cluster as the member attribute
 * {@value #URL_ATTRIBUTE} (see {@link AdvertisedUrl}), so that each console links to the others'; it
 * removes it when it stops.
 */
public final class HttpApi implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HttpApi.class);

    /**
     * The member attribute holding the base URL of a member's HTTP API and web console, such as
     * {@code http://10.0.0.11:8080/}; members without the API do not publish it.
     */
    public static final String URL_ATTRIBUTE = "http.url";

    /** On a successful {@code /metrics} answer: the uuid of the member measured, kept across its restarts. */
    static final String MEMBER = "X-Legio-Member";

    /**
     * On a successful {@code /metrics} answer: the {@link io.fginc.legio.MemberInfo#generation()} of that
     * member, in decimal. Another value means that the counters may have restarted from zero.
     */
    static final String GENERATION = "X-Legio-Generation";

    /**
     * On a successful {@code /metrics} answer: the clock of that member just before it read the first
     * measure, in milliseconds since the epoch (UTC). Every measure of the body was read after it.
     */
    static final String SAMPLED_AT = "X-Legio-Sampled-At";

    /** For a server that sends nothing. */
    static final Telemetry NO_TELEMETRY = new Telemetry() {
        @Override
        public void joined(LegioNode node) {}

        @Override
        public void close() {}
    };

    private final LegioNode legio;
    private final HttpServer server;
    private final String url;
    private final PortableApi portable;
    private final MaintenanceApi maintenance;
    private final LogLevels levels;
    private final MaintenanceAccess access;
    private final IncidentHistory history;
    private final AdminAudit audit;
    private final boolean published;

    /** The administration history of this member, for the other services of the server. */
    AdminAudit audit() {
        return audit;
    }

    int awaitExit() {
        return maintenance.exit.join();
    }

    private HttpApi(
            LegioNode legio,
            HttpServer server,
            String url,
            PortableApi portable,
            MaintenanceApi maintenance,
            LogLevels levels,
            IncidentHistory history,
            MaintenanceAccess access,
            AdminAudit audit,
            boolean published) {
        this.audit = audit;
        this.published = published;
        this.access = access;
        this.history = history;
        this.portable = portable;
        this.maintenance = maintenance;
        this.levels = levels;
        this.legio = legio;
        this.server = server;
        this.url = url;
    }

    /** How many ports {@link #start} tries, from the first one, when it may pick another port. */
    static final int PORT_ATTEMPTS = 100;

    /**
     * Starts the API on {@code port}. With {@code autoIncrement}, a port in use is skipped and the
     * next one tried, up to {@link #PORT_ATTEMPTS} ports; {@link #port()} tells which one was taken.
     * Without {@code webUi}, {@code /} and {@code /ui/} answer 404; the JSON API stays.
     *
     * @param advertise the base URL, or host[:port], to publish instead of the detected one (see
     *                  {@link AdvertisedUrl}); null for the detected one
     * @throws BindException when no port could be bound
     * @throws IllegalArgumentException when {@code advertise} is malformed
     */
    static HttpApi start(LegioNode legio, int port, boolean autoIncrement, boolean webUi) throws IOException {
        return start(legio, port, autoIncrement, webUi, HttpSecurity.NONE, null);
    }

    static HttpApi start(
            LegioNode legio, int port, boolean autoIncrement, boolean webUi, HttpSecurity security, String advertise)
            throws IOException {
        return start(
                legio, port, autoIncrement, webUi, security, advertise, HttpKeyLimit.fromEnvironment(System.getenv()));
    }

    static HttpApi start(
            LegioNode legio,
            int port,
            boolean autoIncrement,
            boolean webUi,
            HttpSecurity security,
            String advertise,
            HttpKeyLimit keys)
            throws IOException {
        return start(
                legio, port, autoIncrement, webUi, security, advertise, keys, null, WebTheme.DEFAULT, NO_TELEMETRY);
    }

    static HttpApi start(
            LegioNode legio,
            int port,
            boolean autoIncrement,
            boolean webUi,
            HttpSecurity security,
            String advertise,
            HttpKeyLimit keys,
            LegioConfig config,
            WebTheme theme,
            Telemetry telemetry)
            throws IOException {
        return start(
                legio,
                null,
                port,
                autoIncrement,
                webUi,
                security,
                advertise,
                keys,
                config,
                theme,
                telemetry,
                null,
                DurableBatchesApi.DEFAULT_OBJECTS);
    }

    /** @param address where to listen, or null for the default ({@link HttpAddress#choose}) */
    static HttpApi start(
            LegioNode legio,
            InetAddress address,
            int port,
            boolean autoIncrement,
            boolean webUi,
            HttpSecurity security,
            String advertise,
            HttpKeyLimit keys,
            LegioConfig config,
            WebTheme theme,
            Telemetry telemetry,
            RecentLogs recent,
            String batchObjects)
            throws IOException {
        boolean managed = config != null && config.trustDirectory() != null;
        return start(
                legio,
                bind(legio, address, port, autoIncrement ? PORT_ATTEMPTS : 1, security, managed),
                webUi,
                security,
                advertise,
                keys,
                config,
                theme,
                telemetry,
                recent,
                batchObjects);
    }

    /**
     * Local clients and demos only. The operating system chooses the loopback port. Serves the web
     * console too.
     */
    public static HttpApi local(LegioNode legio) throws IOException {
        return local(legio, HttpSecurity.NONE, true);
    }

    /** Loopback-only server for demos with named clients and no operator token. */
    public static HttpApi local(LegioNode legio, String clients) throws IOException {
        HttpSecurity security = HttpSecurity.fromEnvironment(java.util.Map.of("LEGIO_HTTP_CLIENTS", clients));
        return local(legio, security, true);
    }

    static HttpApi local(LegioNode legio, HttpSecurity security, boolean webUi) throws IOException {
        HttpLimits.install(System.getenv());
        HttpKeyLimit keys = HttpKeyLimit.fromEnvironment(System.getenv());
        return start(
                legio,
                HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0),
                webUi,
                security,
                null,
                keys,
                null,
                WebTheme.DEFAULT,
                NO_TELEMETRY,
                null,
                DurableBatchesApi.DEFAULT_OBJECTS);
    }

    private static HttpApi start(
            LegioNode legio,
            HttpServer server,
            boolean webUi,
            HttpSecurity configured,
            String advertise,
            HttpKeyLimit keys,
            LegioConfig config,
            WebTheme theme,
            Telemetry telemetry,
            RecentLogs recent,
            String batchObjects) {
        HttpSecurity security = configured.withSignInLimit();
        String url;
        boolean published = AdvertisedUrl.reachable(
                advertise, server.getAddress(), legio.localMember().host());
        try {
            url = AdvertisedUrl.of(
                    advertise,
                    security.tls() == null ? "http" : "https",
                    server.getAddress(),
                    legio.localMember().host());
        } catch (IllegalArgumentException e) {
            server.stop(0);
            throw e;
        }
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        BrowserGuard guard = security.authenticator() != null
                ? null
                : new BrowserGuard(
                        security.allowedHosts(),
                        java.util.Arrays.asList(
                                java.net.URI.create(url).getHost(),
                                legio.localMember().host()));
        server.createContext("/health/safe/", new SafetyProbe(legio));
        server.createContext("/health/live", ex -> send(ex, 200, "UP"));
        server.createContext("/health/ready", ex -> {
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            ex.getResponseHeaders()
                    .set(
                            io.fginc.legio.api.protocol.ServiceWire.PROTOCOL_HEADER,
                            io.fginc.legio.api.protocol.ServiceWire.PROTOCOL);
            ex.getResponseHeaders()
                    .set(
                            io.fginc.legio.api.protocol.ServiceWire.CAPABILITIES_HEADER,
                            io.fginc.legio.api.protocol.ServiceWire.capabilities(legio.capabilities()));
            if (legio.inMaintenance()) send(ex, 503, "MAINTENANCE");
            else send(ex, legio.isReady() ? 200 : 503, legio.isReady() ? "READY" : "JOINING");
        });
        guarded(
                server,
                security,
                guard,
                "/members",
                ex -> send(
                        ex, 200, legio.members().stream().map(Member::toString).collect(Collectors.joining("\n"))));
        guarded(server, security, guard, "/cluster/logs/recent", ex -> {
            if (security.authenticator() == null) Http.sendError(ex, 403, "Operator token required");
            else if (recent == null) Http.sendError(ex, 404, "Logs unavailable");
            else recent.read(ex, legio.localMember().uuid());
        });
        var metrics = new NodeMetrics(legio);
        restricted(server, security, guard, "/metrics", MapAccess::metrics, ex -> {
            if (!ex.getRequestURI().getRawPath().equals("/metrics")) {
                send(ex, 404, "");
            } else if (Http.readOnly(ex)) {
                long sampledAt = System.currentTimeMillis();
                byte[] body = metrics.prometheus().getBytes(StandardCharsets.UTF_8);
                identify(legio, sampledAt, ex);
                Http.sendBytes(ex, 200, body, "text/plain; version=0.0.4; charset=utf-8");
            }
        });
        var audit = new AdminAudit(legio, security.audit(), security.operations());
        var levels = new LogLevels();
        guarded(server, security, guard, "/cluster/logs", ex -> levels.handle(legio, ex))
                .getFilters()
                .addFirst(audit);
        guarded(server, security, guard, "/cluster/observe/", ex -> observe(legio, ex));
        guarded(server, security, guard, "/cluster/audit", audit::read);
        var maintenance = new MaintenanceApi(legio, config == null ? Long.MAX_VALUE : config.offHeapMaxBytes());
        var access = MaintenanceAccess.create(
                legio, config, security, url, server.getAddress().getPort());
        var maintenanceContext = authenticated(server, security, guard, "/cluster/maintenance", maintenance::handle);
        if (access != null) maintenanceContext.setAuthenticator(access);
        maintenanceContext.getFilters().addFirst(audit);
        guarded(server, security, guard, "/cluster/state", ex -> {
                    if (!"/cluster/state".equals(ex.getRequestURI().getPath())) {
                        send(ex, 404, "Not found");
                        return;
                    }
                    switch (ex.getRequestMethod()) {
                        case "PUT" -> {
                            if (!MapAccess.administrator(ex)) return;
                            String value = queryParameter(ex, "value");
                            io.fginc.legio.ClusterState state;
                            try {
                                state = io.fginc.legio.ClusterState.valueOf(
                                        value == null ? "" : value.strip().toUpperCase(java.util.Locale.ROOT));
                            } catch (IllegalArgumentException invalid) {
                                send(ex, 400, "Expected ACTIVE, FROZEN or PASSIVE");
                                return;
                            }
                            legio.setClusterState(state);
                        }
                        case "GET" -> {}
                        default -> {
                            send(ex, 405, "Expected GET or PUT");
                            return;
                        }
                    }
                    boolean json = "json".equals(queryParameter(ex, "format"));
                    send(
                            ex,
                            200,
                            io.fginc.legio.reports.ClusterReports.state(legio, null, json),
                            json ? "application/json" : "text/plain");
                })
                .getFilters()
                .addFirst(audit);
        guarded(server, security, guard, "/cluster/tls", ex -> tls(legio, ex))
                .getFilters()
                .addFirst(audit);
        for (String action : List.of("members", "partitions", "migrations", "quorum", "attribute", "metrics")) {
            String path = "/cluster/" + action;
            HttpContext context = guarded(server, security, guard, path, ex -> {
                if (!path.equals(ex.getRequestURI().getRawPath())) {
                    Http.sendError(ex, 404, "Not found");
                    return;
                }
                boolean write = ex.getRequestMethod().equals("PUT") && action.equals("attribute");
                if (!write && !ex.getRequestMethod().equals("GET")) {
                    Http.sendError(ex, 405, "Unsupported method");
                    return;
                }
                if (write && !MapAccess.administrator(ex)) return;
                try {
                    boolean json = !"text".equals(queryParameter(ex, "format"));
                    String value = write ? queryParameter(ex, "value") : null;
                    if (write && value == null) throw new IllegalArgumentException();
                    String result = io.fginc.legio.reports.ClusterReports.admin(
                            legio, action, queryParameter(ex, "key"), value, json);
                    send(ex, 200, result, json ? "application/json" : "text/plain");
                } catch (IllegalArgumentException e) {
                    Http.sendError(ex, 400, "Invalid member attribute");
                } catch (RuntimeException e) {
                    Http.sendError(ex, 503, "Cluster unavailable");
                }
            });
            if (action.equals("attribute")) context.getFilters().addFirst(audit);
        }
        guarded(
                        server,
                        security,
                        guard,
                        "/cluster/persistence",
                        admitted(legio, telemetry, ex -> persistence(legio, ex)))
                .getFilters()
                .addFirst(audit);
        NetworkProbe network = new NetworkProbe(legio);
        guarded(server, security, guard, NetworkProbe.PATH, network);
        if (webUi) {
            guarded(server, security, guard, NetworkProbe.LINK, network::link);
            guarded(server, security, guard, NetworkProbe.KEY, network::key);
        }
        SharedClusterInfo clusterInfo = new SharedClusterInfo(legio);
        guarded(server, security, guard, "/info", ex -> info(clusterInfo, ex));
        Observatory observatory = webUi ? new Observatory() : null;
        IncidentHistory history = webUi ? new IncidentHistory(observatory) : null;
        if (history != null) {
            guarded(server, security, guard, IncidentHistory.PATH, history::handle);
            guarded(server, security, guard, IncidentHistory.CP_PATH, history::handle);
            SupportBundle diagnostic = new SupportBundle(history);
            guarded(server, security, guard, SupportBundle.PATH, ex -> {
                if (MapAccess.administrator(ex)) diagnostic.handle(ex);
            });
        }
        if (observatory != null) {
            var views = new ObservatoryViews();
            guarded(server, security, guard, ObservatoryViews.PATH, ex -> {
                if (ex.getPrincipal() == null) Http.sendError(ex, 403, "Operator authentication required");
                else views.handle(ex);
            });
            guarded(server, security, guard, ComputeReport.PATH, new ComputeReport(legio));
            guarded(server, security, guard, DurableReport.PATH, new DurableReport(legio));
            guarded(server, security, guard, WorkflowReport.PATH, new WorkflowReport(legio));
            guarded(server, security, guard, StreamsApi.PATH, new StreamsApi(legio));
            guarded(server, security, guard, JvmReport.PATH, new JvmReport(legio));
            guarded(server, security, guard, TrafficReport.PATH, new TrafficReport(legio));
            guarded(server, security, guard, Observatory.PATH, ex -> {
                if (!Observatory.PATH.equals(ex.getRequestURI().getRawPath())) {
                    send(ex, 404, "");
                } else if (Http.readOnly(ex)) {
                    ex.getResponseHeaders().set("Cache-Control", "no-store");
                    Http.sendJson(ex, 200, observatory.snapshot());
                }
            });
        }
        audit.watch(authenticated(
                server,
                security,
                guard,
                "/maps/",
                admitted(legio, telemetry, ex -> maps(legio, ex, keys, observatory))));
        authenticated(
                        server,
                        security,
                        guard,
                        "/map-ops/",
                        admitted(legio, telemetry, new MapOperationsApi(legio, false, keys)::handle))
                .getFilters()
                .addFirst(audit);
        audit.watch(authenticated(
                server,
                security,
                guard,
                "/replicated/",
                admitted(legio, telemetry, new MapOperationsApi(legio, true, keys)::handle)));
        audit.watch(
                authenticated(server, security, guard, "/stats/", admitted(legio, telemetry, ex -> stats(legio, ex))));
        audit.watch(authenticated(
                server,
                security,
                guard,
                "/api/maps",
                admitted(legio, telemetry, new MapsApi(legio, clusterInfo)::handle)));
        audit.watch(guarded(
                server,
                security,
                guard,
                "/file-ops/",
                admitted(legio, telemetry, new FileOperationsApi(legio)::handle)));
        audit.watch(guarded(
                server, security, guard, "/api/files", admitted(legio, telemetry, new FilesApi(legio)::handle)));
        var batches = new JobsApi(legio, new DurableBatchesApi(legio, batchObjects));
        audit.watch(authenticated(server, security, guard, "/batches/", admitted(legio, telemetry, batches::batch)));
        audit.watch(authenticated(
                server,
                security,
                guard,
                WorkflowsApi.PATH,
                admitted(legio, telemetry, new WorkflowsApi(legio, batchObjects)::handle)));
        audit.watch(guarded(server, security, guard, "/compute/", admitted(legio, telemetry, batches::handle)));
        audit.watch(guarded(
                server,
                security,
                guard,
                ApplicationsApi.PATH,
                admitted(legio, telemetry, new ApplicationsApi(legio)::handle)));
        audit.watch(guarded(
                server, security, guard, DatasetsApi.PATH, admitted(legio, telemetry, new DatasetsApi(legio)::handle)));
        audit.watch(authenticated(
                server, security, guard, EventsApi.PATH, admitted(legio, telemetry, new EventsApi(legio)::handle)));
        audit.watch(authenticated(
                server,
                security,
                guard,
                StructuresApi.PATH,
                admitted(legio, telemetry, new StructuresApi(legio, keys)::handle)));
        audit.watch(authenticated(
                server,
                security,
                guard,
                "/v1/",
                admitted(legio, telemetry, new ClientApi(legio, keys, observatory)::handle)));
        var portable = new PortableApi(legio, keys);
        // Its destructions are administration changes, recorded even without an audit of the operations.
        authenticated(server, security, guard, PortableApi.PATH, admitted(legio, telemetry, portable::handle))
                .getFilters()
                .addFirst(audit);
        WebUi ui = webUi ? WebUi.load(theme) : null;
        guarded(server, security, guard, "/", ex -> {
            if (ui == null) {
                send(ex, 404, "Web console turned off (LEGIO_UI=false)");
            } else {
                ui.handle(ex);
            }
        });
        server.start();
        if (published) legio.setMemberAttribute(URL_ATTRIBUTE, url);
        if (history != null) history.start(legio);
        return new HttpApi(legio, server, url, portable, maintenance, levels, history, access, audit, published);
    }

    /**
     * {@code GET /cluster/tls}: the certificates of this member, as JSON. {@code POST} reads its TLS stores
     * again first: 409 with the reason in {@code failure} when they are refused, the previous ones staying
     * in use. 404 when this member uses no TLS.
     */
    private static void tls(LegioNode legio, HttpExchange ex) throws IOException {
        boolean reload = ex.getRequestMethod().equals("POST");
        if (!"/cluster/tls".equals(ex.getRequestURI().getRawPath())
                || legio.tlsStatus().isEmpty()) {
            Http.sendError(ex, 404, "No TLS on this member");
            return;
        }
        if (!reload && !Http.readOnly(ex)) return;
        if (reload && !MapAccess.administrator(ex)) return;
        int code = 200;
        if (reload) {
            try {
                legio.reloadTls();
            } catch (LegioException refused) {
                code = 409;
            }
        }
        TlsStatus status = legio.tlsStatus().orElseThrow();
        Http.sendJson(
                ex,
                code,
                new Json()
                        .object()
                        .field("expires", status.expires().toString())
                        .field("reloads", status.reloads())
                        .field("failures", status.failures())
                        .field("failure", status.failure())
                        .end());
    }

    /**
     * {@code GET /cluster/persistence}: where this member is in the restart of its persistent maps,
     * and its journal, as JSON. {@code POST /cluster/persistence/accept-loss}: accepts, for the whole
     * cluster, the loss of the partitions whose copies did not come back. {@code POST
     * /cluster/persistence/backup?name=<name>}: backs the persistent maps up under {@code
     * LEGIO_BACKUP_DIR} on this member (name by default: {@code backup-<UTC time>}); {@code POST
     * /cluster/persistence/restore?name=<name>}: restores one. Both answer the backup as JSON; 400
     * for a bad name, 409 when refused (no backup directory, restart under way, directory taken or
     * missing), 500 when a copy or a file fails.
     */
    private static void persistence(LegioNode legio, HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        if ("/cluster/persistence/backup".equals(path) || "/cluster/persistence/restore".equals(path)) {
            if (!"POST".equals(ex.getRequestMethod())) {
                send(ex, 405, "Expected POST");
                return;
            }
            if (!MapAccess.administrator(ex)) return;
            boolean backup = path.endsWith("/backup");
            String name = queryParameter(ex, "name");
            if (name == null && backup) {
                name = Reports.defaultBackupName(java.time.Instant.now());
            } else if (name == null) {
                send(ex, 400, "Expected ?name=<backup name>");
                return;
            }
            io.fginc.legio.BackupInfo info;
            try {
                if ("fields".equals(queryParameter(ex, "format"))) {
                    var mode = io.fginc.legio.api.Administration.Restore.valueOf(
                            java.util.Objects.requireNonNullElse(queryParameter(ex, "mode"), "REQUIRE_PERSISTENCE"));
                    try {
                        var result = backup
                                ? legio.admin().backupMaps(name)
                                : legio.admin().restoreMaps(name, mode);
                        send(ex, 200, io.fginc.legio.api.protocol.ObservationWire.encode(result));
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        send(ex, 503, "Interrupted");
                    }
                    return;
                }
                info = backup ? legio.backupMaps(name) : legio.restoreMaps(name);
            } catch (IllegalArgumentException invalid) {
                send(ex, 400, invalid.getMessage());
                return;
            } catch (IllegalStateException refused) {
                send(ex, 409, refused.getMessage());
                return;
            } catch (io.fginc.legio.api.LegioException failed) {
                log.warn("HTTP {} {} failed", ex.getRequestMethod(), ex.getRequestURI(), failed);
                Http.sendError(ex, 500, (backup ? "Backup" : "Restore") + " failed: see the server log");
                return;
            }
            boolean json = !"text".equals(queryParameter(ex, "format"));
            send(ex, 200, Reports.backup(name, info, json), json ? "application/json" : "text/plain");
            return;
        }
        if ("/cluster/persistence/accept-loss".equals(path)) {
            if (!"POST".equals(ex.getRequestMethod())) {
                send(ex, 405, "Expected POST");
                return;
            }
            if (!MapAccess.administrator(ex)) return;
            try {
                legio.acceptDataLoss();
            } catch (IllegalStateException refused) {
                send(ex, 409, refused.getMessage());
                return;
            }
        } else if (!"/cluster/persistence".equals(path)) {
            send(ex, 404, "Not found");
            return;
        } else if (!"GET".equals(ex.getRequestMethod())) {
            send(ex, 405, "Expected GET");
            return;
        }
        boolean json = !"text".equals(queryParameter(ex, "format"));
        send(ex, 200, Reports.persistence(legio.persistence(), json), json ? "application/json" : "text/plain");
    }

    /**
     * Admission closes before checking peers, including for operations this member would proxy. The map
     * operations of an admitted request belong to the trace of its caller.
     */
    private static HttpHandler admitted(LegioNode legio, Telemetry telemetry, HttpHandler handler) {
        return exchange -> {
            if (legio.inMaintenance()) Http.sendError(exchange, 503, "Member in maintenance");
            else
                io.fginc.legio.MapTraffic.fromHttp(() -> {
                    try (var _ = telemetry.received(exchange.getRequestHeaders()::getFirst)) {
                        handler.handle(exchange);
                    }
                    return null;
                });
        };
    }

    /** Names the local process and the time of its sample in the headers of a {@code /metrics} answer. */
    private static void identify(LegioNode legio, long sampledAt, HttpExchange ex) {
        String uuid = legio.localMember().uuid();
        Long generation = legio.memberGenerations().get(uuid);
        if (generation == null) {
            // Once this member has left, only the full report still lists it.
            generation = legio.info().members().stream()
                    .filter(io.fginc.legio.MemberInfo::local)
                    .findFirst()
                    .orElseThrow()
                    .generation();
        }
        var headers = ex.getResponseHeaders();
        headers.set(MEMBER, uuid);
        headers.set(GENERATION, Long.toString(generation));
        headers.set(SAMPLED_AT, Long.toString(sampledAt));
    }

    /** A context for the operator only, behind the authenticator when there is one. */
    private static HttpContext guarded(
            HttpServer server, HttpSecurity security, BrowserGuard guard, String path, HttpHandler handler) {
        return restricted(server, security, guard, path, MapAccess::operator, handler);
    }

    /**
     * A context for every known caller, whose handler checks the rights on what is asked. A caller that
     * may only read the metrics is refused before the handler.
     */
    private static HttpContext authenticated(
            HttpServer server, HttpSecurity security, BrowserGuard guard, String path, HttpHandler handler) {
        return restricted(server, security, guard, path, ex -> !MapAccess.metricsOnly(ex), handler);
    }

    /** A context for the callers {@code allowed}, behind the authenticator if any, else the browser guard. */
    private static HttpContext restricted(
            HttpServer server,
            HttpSecurity security,
            BrowserGuard guard,
            String path,
            Predicate<HttpExchange> allowed,
            HttpHandler handler) {
        HttpContext context = server.createContext(path, ex -> {
            if (allowed.test(ex)) handler.handle(ex);
            else Http.sendError(ex, 403, "Forbidden");
        });
        if (security.authenticator() != null) {
            context.setAuthenticator(security.authenticator());
        } else {
            context.getFilters().add(guard);
        }
        return context;
    }

    private static HttpServer bind(
            LegioNode legio, InetAddress configured, int first, int attempts, HttpSecurity security, boolean managed)
            throws IOException {
        HttpLimits.install(System.getenv());
        SSLContext tls = security.tls() == null ? null : legio.followTls(security.tls());
        InetAddress address = HttpAddress.choose(configured, security);
        for (int port = first; ; port++) {
            try {
                // macOS would share the port with a program that holds it on every interface.
                if (configured == null && address.isLoopbackAddress())
                    HttpAddress.probe(new InetSocketAddress(HttpAddress.ALL, port));
                if (tls == null) {
                    return HttpServer.create(new InetSocketAddress(address, port), 0);
                }
                HttpsServer https = HttpsServer.create(new InetSocketAddress(address, port), 0);
                https.setHttpsConfigurator(new HttpsConfigurator(tls) {
                    @Override
                    public void configure(HttpsParameters parameters) {
                        SSLParameters ssl = tls.getDefaultSSLParameters();
                        ssl.setProtocols(new String[] {"TLSv1.3"});
                        if (managed) ssl.setWantClientAuth(true);
                        parameters.setSSLParameters(ssl);
                    }
                });
                return https;
            } catch (BindException e) {
                if (port - first + 1 >= attempts) {
                    String range = attempts == 1 ? "Port " + first : "Ports " + first + "-" + port;
                    throw new BindException(range + " already in use: free it or set LEGIO_HTTP_PORT");
                }
            }
        }
    }

    /** The port taken. */
    public int port() {
        return server.getAddress().getPort();
    }

    /** Whether the other members know {@link #url}. */
    boolean published() {
        return published;
    }

    /** Where the API listens. */
    InetAddress address() {
        return server.getAddress().getAddress();
    }

    /**
     * The base URL of the API, ending with {@code /}. The other members know it, unless it only leads
     * to this machine while the member is known by another address.
     */
    public String url() {
        return url;
    }

    /** Stops serving and withdraws the published URL; requests in progress get one second to finish. */
    @Override
    public void close() {
        stop();
    }

    void stop() {
        try {
            if (url.equals(legio.memberAttributes().get(URL_ATTRIBUTE))) {
                legio.setMemberAttribute(URL_ATTRIBUTE, null);
            }
        } catch (RuntimeException e) {
            log.debug("URL not withdrawn: the node is stopping");
        } finally {
            portable.close();
            if (access != null) access.close();
            if (history != null) history.close();
            server.stop(1);
            levels.close();
        }
    }

    /** Asks every member; one that does not answer within the call timeout is reported as unknown. */
    static void info(SharedClusterInfo clusterInfo, HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equals("GET")) {
            send(ex, 405, "");
            return;
        }
        String query = ex.getRequestURI().getRawQuery();
        boolean text = query != null && List.of(query.split("&")).contains("format=text");
        try {
            SharedClusterInfo.Reading reading = clusterInfo.read(ex);
            if (text) send(ex, 200, Reports.info(reading.info(), false));
            else if (SharedClusterInfo.accepted(ex))
                Http.sendPolled(ex, Reports.polledInfo(reading.info(), reading.ageMillis()));
            else send(ex, 200, Reports.info(reading.info(), true), "application/json");
        } catch (RuntimeException e) {
            log.warn("HTTP GET /info failed", e);
            Http.sendError(ex, 500, "Cluster information unavailable: see the server log");
        }
    }

    /** Entries {@code GET /maps/<map>} lists by default. */
    static final int LIST_PAGE = 1_000;

    /** Header naming the cursor of the next page of {@code GET /maps/<map>}; absent after the last one. */
    static final String NEXT_CURSOR = "Legio-Next-Cursor";

    private static void maps(LegioNode legio, HttpExchange ex, HttpKeyLimit keys, Observatory observatory)
            throws IOException {
        try {
            String[] parts =
                    ex.getRequestURI().getRawPath().substring("/maps/".length()).split("/", 2);
            String name = decode(parts[0]);
            if (!MapAccess.allow(ex, name, !ex.getRequestMethod().equals("GET"))) return;
            if (parts.length == 1 || parts[1].isEmpty()) {
                LegioMap<String, String> map = legio.memberMap(name);
                // one page, never the whole map: the next one is named in a header
                int limit = Http.intParameter(ex, "limit", LIST_PAGE, 1, LegioMap.MAX_PAGE);
                String cursor = Http.queryParameter(ex, "cursor");
                MapPage<Map.Entry<String, String>> page =
                        map.page(cursor == null || cursor.isEmpty() ? null : cursor, limit);
                if (page.hasNext()) ex.getResponseHeaders().set(NEXT_CURSOR, page.next());
                send(
                        ex,
                        200,
                        page.items().stream()
                                .map(e -> e.getKey() + "=" + e.getValue())
                                .collect(Collectors.joining("\n")));
                return;
            }
            String key = decode(parts[1]);
            if (!keys.allows(ex, key)) return;
            var map = legio.map(name, Http.consistency(ex));
            switch (ex.getRequestMethod()) {
                case "GET" -> {
                    String value = MapTiming.measure(observatory, false, () -> map.get(key));
                    send(ex, value == null ? 404 : 200, value == null ? "" : value);
                }
                case "PUT" -> {
                    byte[] body = ex.getRequestBody().readNBytes(ClientApi.MAX_BYTES + 1);
                    if (body.length > ClientApi.MAX_BYTES) {
                        Http.sendError(ex, 413, "Value too large: at most " + ClientApi.MAX_BYTES + " bytes");
                        return;
                    }
                    String value = new String(body, StandardCharsets.UTF_8);
                    String ttl = queryParameter(ex, "ttl");
                    Duration expiry = ttl == null ? null : Duration.ofSeconds(Long.parseLong(ttl));
                    String previous = MapTiming.measure(
                            observatory,
                            true,
                            () -> expiry == null ? map.put(key, value) : map.put(key, value, expiry));
                    send(ex, previous == null ? 201 : 200, previous == null ? "" : previous);
                }
                case "DELETE" -> {
                    String previous = MapTiming.measure(observatory, true, () -> map.remove(key));
                    send(ex, previous == null ? 404 : 200, previous == null ? "" : previous);
                }
                default -> {
                    ex.getResponseHeaders().set("Allow", "GET, PUT, DELETE");
                    send(ex, 405, "");
                }
            }
        } catch (ClassCastException e) {
            Http.sendError(ex, 409, MapOperationsApi.NOT_TEXT);
        } catch (IllegalArgumentException e) {
            send(ex, 400, "Invalid request");
        } catch (LegioException e) {
            send(ex, 503, "Unavailable");
        } catch (RuntimeException e) {
            log.warn("HTTP {} {} failed", ex.getRequestMethod(), ex.getRequestURI(), e);
            Http.sendError(ex, 500, "Map operation failed: see the server log");
        }
    }

    private static void stats(LegioNode legio, HttpExchange ex) throws IOException {
        try {
            String name = decode(ex.getRequestURI().getRawPath().substring("/stats/".length()));
            if (!MapAccess.allow(ex, name, false)) return;
            LegioMap<?, ?> map = legio.memberMap(name);
            MapStats s = queryParameter(ex, "local") != null ? map.localStats() : map.stats();
            send(ex, 200, MapReports.stats(name, s, false));
        } catch (RuntimeException e) {
            log.warn("HTTP {} {} failed", ex.getRequestMethod(), ex.getRequestURI(), e);
            Http.sendError(ex, 500, "Statistics unavailable: see the server log");
        }
    }

    private static void observe(LegioNode node, HttpExchange ex) throws IOException {
        if (!Http.readOnly(ex)) return;
        var view = node.observe();
        try {
            String body = switch (ex.getRequestURI().getRawPath()) {
                case "/cluster/observe/info" -> ObservationWire.encode(view.info());
                case "/cluster/observe/cluster" -> ObservationWire.encode(view.clusterInfo());
                case "/cluster/observe/persistence" -> ObservationWire.encode(view.persistence());
                case "/cluster/observe/maintenance" -> ObservationWire.encode(view.maintenanceStatus());
                case "/cluster/observe/jvm" ->
                    ObservationWire.encode(view.jvmInfo(new io.fginc.legio.api.Observation.Target(
                            java.util.Objects.requireNonNullElse(queryParameter(ex, "uuid"), ""),
                            Long.parseLong(queryParameter(ex, "generation")))));
                default -> null;
            };
            if (body == null) Http.sendError(ex, 404, "Not found");
            else send(ex, 200, body);
        } catch (IllegalArgumentException invalid) {
            Http.sendError(ex, 400, "Invalid target");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            Http.sendError(ex, 503, "Interrupted");
        } catch (io.fginc.legio.api.LegioException unavailable) {
            Http.sendError(ex, 409, "Observation unavailable");
        }
    }
}
