package io.fginc.legio.console;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.cli.TrustObserver;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.reports.AboutReport;
import io.fginc.legio.reports.ComputeReport;
import io.fginc.legio.reports.DurableReport;
import io.fginc.legio.reports.FileDownload;
import io.fginc.legio.reports.FileReports;
import io.fginc.legio.reports.HttpLimits;
import io.fginc.legio.reports.IncidentHistory;
import io.fginc.legio.reports.Json;
import io.fginc.legio.reports.JvmReport;
import io.fginc.legio.reports.MapExplorer;
import io.fginc.legio.reports.NetworkProbe;
import io.fginc.legio.reports.Observatory;
import io.fginc.legio.reports.ObservatoryViews;
import io.fginc.legio.reports.SupportBundle;
import io.fginc.legio.reports.TrafficReport;
import io.fginc.legio.reports.WebAssets;
import io.fginc.legio.reports.WebTheme;
import io.fginc.legio.reports.WorkflowReport;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/**
 * The local web page of {@code legio-console --ui}, served by the JDK's HTTP server next to the
 * shell, on the loopback interface unless {@code --ui-bind} says otherwise. Two random 256-bit
 * values are drawn at start:
 * <ul>
 *   <li>the <em>link</em> token, which only the printed (and opened) URL holds, good for one use:
 *       the first {@code GET /?token=} answers with a page that navigates to {@code /} and a cookie
 *       ({@code HttpOnly}, {@code SameSite=Strict}), so the token leaves the address bar at once,
 *       and the token is spent. The browser is opened on a private file (owner only) that leads to
 *       the URL, never on the URL itself: a command's arguments are visible to every user of the
 *       machine;</li>
 *   <li>the <em>session</em> token, in that cookie and in the page. Reads ({@code GET}: the page,
 *       its files, the event stream, downloads) accept the cookie; every other request must carry it
 *       in the {@code X-Legio-Token} header, which another site's page cannot add: a cookie alone
 *       never writes, even from another local site whose requests the browser would send it with.</li>
 * </ul>
 * Other pages of the browser and other users of the machine get a 401.
 *
 * <ul>
 *   <li>{@code GET /?token=...}: the page; {@code GET /ui/<file>}: its files, its own and those it
 *       shares with the web console of {@code legio-server} ({@link WebAssets})</li>
 *   <li>{@code GET /?from=member}: a static navigation to the session-protected page, without
 *       credentials or cluster data, for links from a different site</li>
 *   <li>{@code POST /api/network?peers=id1,id2}: one round of direct membership pings
 *       to the listed remote members ({@link NetworkProbe})</li>
 *   <li>{@code GET /api/rolling}: current restart plan. A POST confirms, advances or suspends it.</li>
 *   <li>{@code GET /api/events}: the live cluster view ({@link LiveEvents})</li>
 *   <li>{@code POST /api/run}, form {@code w=put&w=cities&w=FR&w=Paris} (the words of a command,
 *       parsed as the shell's: options before or after the operands, {@code --} ends them) or
 *       {@code line=put cities FR "New York"} (a line of the page's terminal): runs it through the
 *       shell's commands ({@link WebShells}): {@code {"code":0,"output":"...","errors":"",
 *       "finished":false,"prompt":"legio> "}}</li>
 *   <li>{@code GET /api/sql/tables}, {@code GET /api/sql/table?path=tree/dir}: the Parquet tables of the cluster and
 *       the columns of one ({@link SqlStudio})</li>
 *   <li>{@code POST /api/sql/explain} and {@code POST /api/sql/run}, body {@code sql=SELECT ...}: a query's plan, or
 *       its start, with {@code joins=COPY} or {@code joins=REDISTRIBUTE} to choose how tables are joined;
 *       {@code GET /api/sql/run}: the last query and its rows; {@code POST /api/sql/cancel}, body
 *       {@code id=...}</li>
 *   <li>{@code GET /api/jobs}: the jobs, schedules and services of the cluster ({@link Registrations});
 *       {@code POST /api/jobs/cancel} and {@code POST /api/jobs/remove}, body {@code id=...}</li>
 *   <li>{@code GET /api/files?path=dir}: a directory of the console's tree {@code legio:/demo/}, as
 *       the server's {@code /api/files/demo} ({@link FileReports})</li>
 *   <li>{@code GET /api/files/content?path=f}: a file's bytes, as an attachment;
 *       {@code PUT /api/files/content?path=f}: writes the request body there, parents created</li>
 *   <li>{@code POST /api/quit}: leaves the cluster and ends the console, like {@code quit} in the
 *       shell</li>
 * </ul>
 */
final class WebConsole implements AutoCloseable {

    /** The header the page's calls carry the token in. */
    static final String TOKEN_HEADER = "X-Legio-Token";

    private static final System.Logger log = System.getLogger(WebConsole.class.getName());
    // Separate from http.url, which maintenance commands use for the server API.
    private static final String URL_ATTRIBUTE = "legio.console.url";
    private static final String NO_SESSION = "Session absente ou invalide. Ouvrez le lien affiché par legio-console.";
    private static final String RESOURCES = "/io/fginc/legio/console/ui/";
    private static final List<String> OWN_FILES = List.of("index.html", "console.js", "console.css", "rolling.js");
    /** SQL Studio, built by Vite from src/main/web. */
    private static final Pattern STUDIO = Pattern.compile("studio/(?:[\\w-]+/)*[\\w.-]+\\.(?:js|css|ttf)");

    private static final int MAX_FORM = 1 << 20;

    private final Observatory observatory = new Observatory();
    private final ObservatoryViews views = new ObservatoryViews();
    private final IncidentHistory history = new IncidentHistory(observatory, true);
    private final SupportBundle diagnostic = new SupportBundle(history);

    private final LegioNode legio;
    private final HttpServer server;
    private final ExecutorService executor;
    private final String advertisedUrl;
    private final String token;
    private final String link;
    private final AtomicBoolean linkUsed = new AtomicBoolean();
    private volatile Path opener;
    private final String cookie;
    private final TrustObserver trust;
    private final AtomicBoolean readingTrust = new AtomicBoolean();
    private final Map<String, byte[]> files;
    private final AboutReport about;
    private final ComputeReport computeReport;
    private final DurableReport durableReport;
    private final WorkflowReport workflowReport;
    private final JvmReport jvm;
    private final TrafficReport traffic;
    private final NetworkProbe network;
    private final SqlStudio sql;
    private final WebShells shells;
    private final RollingRestart rolling;
    private final LiveEvents events;
    private final Runnable quit;
    private final AtomicBoolean quitting = new AtomicBoolean();
    private final CountDownLatch closed = new CountDownLatch(1);

    private WebConsole(
            LegioNode legio,
            HttpServer server,
            Runnable quit,
            TrustObserver trust,
            Path profile,
            WebTheme theme,
            JdbcTables databases) {
        this.trust = trust;
        this.sql = new SqlQueries(legio, databases);
        this.legio = legio;
        this.server = server;
        this.quit = quit;
        this.advertisedUrl = baseUrl(legio.localMember().host());
        SecureRandom random = new SecureRandom();
        this.token = secret(random);
        this.link = secret(random);
        // Cookies ignore the port: one name per console, so that two consoles keep their sessions.
        this.cookie = "legio-console-" + server.getAddress().getPort();
        Map<String, byte[]> content = new HashMap<>(WebAssets.shared(theme));
        content.putAll(WebAssets.read(OWN_FILES, name -> WebConsole.class.getResourceAsStream(RESOURCES + name)));
        this.files = Map.copyOf(content);
        this.about = new AboutReport(legio);
        this.computeReport = new ComputeReport(legio);
        this.durableReport = new DurableReport(legio);
        this.workflowReport = new WorkflowReport(legio);
        this.jvm = new JvmReport(legio);
        this.traffic = new TrafficReport(legio);
        this.network = new NetworkProbe(legio);
        var maintenance = new MaintenanceClient(
                legio, profile, server.getAddress().getAddress().isLoopbackAddress(), System.getenv());
        this.shells = new WebShells(legio, maintenance);
        this.rolling = new RollingRestart(legio, maintenance);
        this.events = new LiveEvents(new EmbeddedClient(legio, maintenance));
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);
        server.createContext("/", this::handle);
    }

    private static String secret(SecureRandom random) {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    /**
     * Serves the page of {@code legio}'s console.
     *
     * @param address where to listen; port 0 for one chosen by the system
     * @param quit what {@code POST /api/quit}, or {@code quit} typed in the page, does once
     *     answered: leave the cluster and end the process; run on a thread of its own
     * @throws IOException when the address cannot be bound
     */
    static WebConsole start(LegioNode legio, InetSocketAddress address, Runnable quit) throws IOException {
        return start(legio, address, quit, null, WebTheme.DEFAULT, JdbcTables.NONE);
    }

    static WebConsole start(
            LegioNode legio,
            InetSocketAddress address,
            Runnable quit,
            Path profile,
            WebTheme theme,
            JdbcTables databases)
            throws IOException {
        HttpLimits.install(System.getenv());
        var trust = profile == null
                ? null
                : new TrustObserver(profile, legio.localMember().uuid());
        WebConsole console =
                new WebConsole(legio, HttpServer.create(address, 0), quit, trust, profile, theme, databases);
        console.server.start();
        try {
            console.history.start(legio);
            legio.setMemberAttribute(URL_ATTRIBUTE, console.advertisedUrl);
            return console;
        } catch (RuntimeException e) {
            console.close();
            throw e;
        }
    }

    /**
     * {@link #start}s the page as {@code options} say, prints its URL, warns when it can be reached
     * from other machines and opens it in the default browser unless {@code --no-browser}.
     */
    static WebConsole open(LegioNode legio, WebOptions options, ConsoleOutput out, Runnable quit) throws IOException {
        return open(legio, options, out, quit, null, WebTheme.DEFAULT, JdbcTables.NONE);
    }

    static WebConsole open(
            LegioNode legio,
            WebOptions options,
            ConsoleOutput out,
            Runnable quit,
            Path profile,
            WebTheme theme,
            JdbcTables databases)
            throws IOException {
        WebConsole web = start(legio, options.address(), quit, profile, theme, databases);
        out.println("Web console: " + out.name(web.url()));
        if (!web.loopback()) {
            InetAddress bind = web.server.getAddress().getAddress();
            out.error("Warning: the web console listens on "
                    + (bind.isAnyLocalAddress() ? "every network interface" : bind.getHostAddress())
                    + ", not only on this machine: whoever has the URL, token included, runs commands on this node");
        }
        if (options.browser() && !web.browse()) {
            out.println("No browser could be started: open the URL above");
        }
        return web;
    }

    /** Asks the desktop to open the page, through {@link #opener()}; false when nothing could be started. */
    private boolean browse() {
        try {
            new ProcessBuilder(browserCommand(System.getProperty("os.name", ""), opener()))
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .start();
            return true;
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    /** The command that opens {@code file} in the default browser: the file's path, never the URL. */
    static List<String> browserCommand(String os, Path file) {
        String system = os.toLowerCase(java.util.Locale.ROOT);
        String path = file.toAbsolutePath().toString();
        return system.startsWith("windows")
                ? List.of("rundll32", "url.dll,FileProtocolHandler", path)
                : system.startsWith("mac") ? List.of("open", path) : List.of("xdg-open", path);
    }

    /**
     * A page that leads the browser to {@link #url()}, in a directory and a file only this user can
     * read; deleted once the link is used, or when the console stops.
     */
    Path opener() throws IOException {
        Path dir;
        Path file;
        if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
            dir = Files.createTempDirectory(
                    "legio-console-",
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
            file = Files.createFile(
                    dir.resolve("open.html"),
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        } else {
            dir = Files.createTempDirectory("legio-console-");
            file = Files.createFile(dir.resolve("open.html"));
        }
        String url = url();
        Files.writeString(
                file,
                "<!DOCTYPE html><meta charset=\"utf-8\"><meta name=\"referrer\" content=\"no-referrer\">"
                        + "<meta http-equiv=\"refresh\" content=\"0;url=" + url + "\"><title>Legio console</title>"
                        + "<a href=\"" + url + "\">Legio console</a>\n",
                StandardCharsets.UTF_8);
        opener = file;
        return file;
    }

    /** Deletes the opening page and its directory, if any. */
    private void deleteOpener() {
        Path file = opener;
        if (file == null) return;
        opener = null;
        try {
            Files.deleteIfExists(file);
            Files.deleteIfExists(file.getParent());
        } catch (IOException e) {
            log.log(System.Logger.Level.WARNING, "Web console: cannot delete {0}: {1}", file, e.toString());
        }
    }

    /** The page's address, link token included: the only way in, once. */
    String url() {
        return baseUrl("127.0.0.1") + "?token=" + link;
    }

    /** With a wildcard bind, open locally on loopback but advertise the member's host to peers. */
    private String baseUrl(String wildcardHost) {
        InetSocketAddress bound = server.getAddress();
        InetAddress address = bound.getAddress();
        String host = address.isAnyLocalAddress() ? wildcardHost : address.getHostAddress();
        if (host.contains(":") && !host.startsWith("[")) host = "[" + host + "]";
        return "http://" + host + ":" + bound.getPort() + "/";
    }

    /** True when the page can only be reached from this machine. */
    boolean loopback() {
        return server.getAddress().getAddress().isLoopbackAddress();
    }

    /** The session token: in the {@code X-Legio-Token} header, it opens every request. */
    String token() {
        return token;
    }

    /** How many pages follow the live view. */
    int livePages() {
        return events.pages();
    }

    /** Waits until the page quits the console or {@link #close} is called. */
    void awaitClosed() throws InterruptedException {
        closed.await();
    }

    /** Stops serving: open pages lose their connection. */
    @Override
    public void close() {
        if (closed.getCount() == 0) return;
        try {
            if (advertisedUrl.equals(legio.memberAttributes().get(URL_ATTRIBUTE))) {
                legio.setMemberAttribute(URL_ATTRIBUTE, null);
            }
        } catch (RuntimeException e) {
            log.log(System.Logger.Level.DEBUG, "Console URL not withdrawn: the node is stopping");
        }
        sql.close();
        deleteOpener();
        history.close();
        events.close();
        server.stop(0);
        executor.shutdownNow();
        closed.countDown();
    }

    // --- Requests --------------------------------------------------------------------------

    private void handle(HttpExchange ex) throws IOException {
        boolean stream = false;
        try {
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            ex.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            ex.getResponseHeaders().set("Referrer-Policy", "no-referrer");
            ex.getResponseHeaders().set("Content-Security-Policy", "frame-ancestors 'none'");
            String requested = ex.getRequestURI().getPath();
            if ((requested.equals("/") || requested.equals("/index.html")) && parameter(ex, "token") != null) {
                openSession(ex);
                return;
            }
            // From a different site (even localhost to 127.0.0.1), the first navigation
            // omits the Strict cookie. This static page only navigates to the protected root.
            if (requested.equals("/") && "member".equals(parameter(ex, "from"))) {
                if (allow(ex, "GET")) navigateToPage(ex);
                return;
            }
            if (!authorized(ex)) {
                sendText(ex, 401, NO_SESSION);
                return;
            }
            String path = ex.getRequestURI().getPath();
            String method = ex.getRequestMethod();
            if (path.equals(ObservatoryViews.PATH) || path.startsWith(ObservatoryViews.PATH + "/")) {
                views.handle(ex);
                return;
            }
            switch (path) {
                case "/", "/index.html" -> page(ex, "index.html");
                case "/api/trusted-nodes" -> {
                    if (allow(ex, "GET")) trustedNodes(ex);
                }
                case "/api/events" -> {
                    if (allow(ex, "GET")) {
                        stream = true; // this thread writes to the page until it goes away
                        events.stream(ex);
                    }
                }
                case SupportBundle.PATH -> diagnostic.handle(ex);
                case IncidentHistory.PATH, IncidentHistory.CP_PATH -> history.handle(ex);
                case Observatory.PATH -> {
                    if (allow(ex, "GET")) sendJson(ex, 200, observatory.snapshot());
                }
                case AboutReport.PATH -> about.handle(ex);
                case ComputeReport.PATH -> computeReport.handle(ex);
                case DurableReport.PATH -> durableReport.handle(ex);
                case WorkflowReport.PATH -> workflowReport.handle(ex);
                case JvmReport.PATH -> jvm.handle(ex);
                case TrafficReport.PATH -> traffic.handle(ex);
                case NetworkProbe.PATH -> network.handle(ex);
                case NetworkProbe.LINK -> network.link(ex);
                case NetworkProbe.KEY -> network.key(ex);
                case "/api/datasets/result" -> {
                    if (!allow(ex, "GET")) return;
                    try {
                        sendJson(ex, 200, io.fginc.legio.reports.DatasetReports.result(legio, parameter(ex, "id")));
                    } catch (SecurityException denied) {
                        sendError(ex, 403, "Dataset action access denied");
                    }
                }
                case "/api/rolling" -> {
                    if (method.equals("POST")) {
                        sendJson(
                                ex,
                                200,
                                rolling.command(
                                        parameter(ex, "action"),
                                        parameter(ex, "id"),
                                        ex.getRequestHeaders().getFirst("X-Legio-Rolling-Step")));
                    } else if (allow(ex, "GET")) sendJson(ex, 200, rolling.status());
                }
                case "/api/run" -> {
                    if (allow(ex, "POST")) run(ex);
                }
                case "/api/maps" -> {
                    if (allow(ex, "GET"))
                        sendJson(
                                ex,
                                200,
                                MapExplorer.overview(
                                        legio,
                                        legio.clusterInfo().join(),
                                        name -> true,
                                        parameter(ex, "group"),
                                        parameter(ex, "offset")));
                }
                case SqlStudio.TABLES -> {
                    if (allow(ex, "GET")) files(ex, () -> sendJson(ex, 200, sql.tables()));
                }
                case SqlStudio.TABLE -> {
                    if (allow(ex, "GET")) files(ex, () -> sendJson(ex, 200, sql.table(path(ex))));
                }
                case SqlStudio.EXPLAIN -> {
                    if (allow(ex, "POST")) files(ex, () -> sendJson(ex, 200, explainSql(ex)));
                }
                case SqlStudio.RUN -> {
                    if (!method.equals("POST")) {
                        if (allow(ex, "GET")) sendJson(ex, 200, sql.state());
                    } else if (allow(ex, "POST")) files(ex, () -> runSql(ex));
                }
                case SqlStudio.CANCEL -> {
                    if (allow(ex, "POST")) sendJson(ex, 200, sql.cancel(field(ex, "id")));
                }
                case Registrations.LIST -> {
                    if (allow(ex, "GET")) sendJson(ex, 200, Registrations.list(legio));
                }
                case Registrations.CANCEL -> {
                    if (allow(ex, "POST")) job(ex, "cancelled", legio.jobs()::cancel);
                }
                case Registrations.REMOVE -> {
                    if (allow(ex, "POST")) job(ex, "removed", legio.jobs()::remove);
                }
                case "/api/files" -> {
                    if (allow(ex, "GET")) files(ex, () -> sendJson(ex, 200, directory(path(ex))));
                }
                case "/api/files/content" -> {
                    if (method.equals("PUT")) files(ex, () -> upload(ex, path(ex)));
                    else if (allow(ex, "GET")) files(ex, () -> FileDownload.send(ex, tree(), path(ex)));
                }
                case "/api/quit" -> {
                    if (allow(ex, "POST")) {
                        sendJson(
                                ex,
                                200,
                                new Json().object().field("finished", true).end());
                        quit();
                    }
                }
                default -> {
                    if (path.startsWith("/ui/") && allow(ex, "GET")) {
                        page(ex, path.substring("/ui/".length()));
                    } else if (!path.startsWith("/ui/")) {
                        sendError(ex, 404, "No such resource: " + path);
                    }
                }
            }
        } catch (IllegalArgumentException e) {
            if (ex.getResponseCode() < 0) sendError(ex, 400, e.getMessage());
        } catch (IOException | RuntimeException e) {
            log.log(
                    System.Logger.Level.WARNING,
                    "Web console: {0} {1} failed: {2}",
                    ex.getRequestMethod(),
                    ex.getRequestURI().getPath(),
                    e.toString());
            if (ex.getResponseCode() < 0) sendError(ex, 500, "The console failed: see its log");
        } finally {
            if (!stream) ex.close();
        }
    }

    /**
     * The link token, from the printed URL, opens one session: the cookie, then a navigation to the same
     * page without the token, so that it stays neither in the address bar nor in the page. The token
     * is then spent; the same URL in the browser that holds the session only leads back to the page.
     */
    private void openSession(HttpExchange ex) throws IOException {
        if (!allow(ex, "GET")) return;
        // Only a GET spends the link: a HEAD from a link checker must not.
        boolean link = same(parameter(ex, "token"), this.link)
                && ex.getRequestMethod().equals("GET")
                && linkUsed.compareAndSet(false, true);
        if (!link && !same(sessionCookie(ex), token)) {
            sendText(
                    ex,
                    401,
                    linkUsed.get() && same(parameter(ex, "token"), this.link)
                            ? "Ce lien a déjà été utilisé. Revenez à la page ouverte ou redémarrez legio-console"
                                    + " pour obtenir un nouveau lien."
                            : NO_SESSION);
            return;
        }
        if (link) deleteOpener();
        ex.getResponseHeaders().set("Set-Cookie", cookie + "=" + token + "; Path=/; HttpOnly; SameSite=Strict");
        navigateToPage(ex);
    }

    private static void navigateToPage(HttpExchange ex) throws IOException {
        // A 303 from the file opener keeps the navigation cross-site. Safari then omits the
        // Strict cookie on GET /. Start a new navigation here, preserving the selected tab.
        String next = """
                <!doctype html><meta charset="utf-8"><title>Legio console</title>
                <script>location.replace(location.pathname + location.hash)</script>
                <a href="/">Legio console</a>
                """;
        send(ex, 200, next.getBytes(StandardCharsets.UTF_8), WebAssets.contentType("index.html"));
    }

    /**
     * The session token, compared in constant time: from the header, or for a read from the
     * session cookie.
     */
    private boolean authorized(HttpExchange ex) {
        String given = ex.getRequestHeaders().getFirst(TOKEN_HEADER);
        if (given == null
                && (ex.getRequestMethod().equals("GET") || ex.getRequestMethod().equals("HEAD"))) {
            given = sessionCookie(ex);
        }
        return same(given, token);
    }

    private String sessionCookie(HttpExchange ex) {
        for (String header : ex.getRequestHeaders().getOrDefault("Cookie", List.of())) {
            for (String pair : header.split(";")) {
                int eq = pair.indexOf('=');
                if (eq > 0 && pair.substring(0, eq).strip().equals(cookie))
                    return pair.substring(eq + 1).strip();
            }
        }
        return null;
    }

    private static boolean same(String given, String expected) {
        return given != null
                && MessageDigest.isEqual(
                        given.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8));
    }

    /** True for {@code method} (and HEAD for GET); otherwise answers 405 and returns false. */
    private static boolean allow(HttpExchange ex, String method) throws IOException {
        String actual = ex.getRequestMethod();
        if (actual.equals(method) || (method.equals("GET") && actual.equals("HEAD"))) return true;
        ex.getResponseHeaders().set("Allow", method);
        sendError(ex, 405, "Method not allowed: " + actual);
        return false;
    }

    private void page(HttpExchange ex, String name) throws IOException {
        if (!allow(ex, "GET")) return;
        byte[] bytes = STUDIO.matcher(name).matches() ? resource(name) : files.get(name);
        if (bytes == null) {
            sendError(ex, 404, "No such file: /ui/" + name);
            return;
        }
        if (name.equals("index.html")) {
            // The page's calls carry the session token in a header.
            bytes = new String(bytes, StandardCharsets.UTF_8)
                    .replace("{{token}}", token)
                    .getBytes(StandardCharsets.UTF_8);
        }
        send(ex, 200, bytes, WebAssets.contentType(name));
    }

    /** A file of several megabytes in all, that only SQL Studio asks for: read each time, never kept. */
    private static byte[] resource(String name) throws IOException {
        try (InputStream in = WebConsole.class.getResourceAsStream(RESOURCES + name)) {
            return in == null ? null : in.readAllBytes();
        }
    }

    private void trustedNodes(HttpExchange ex) throws IOException {
        var result = new Json().object();
        if (trust == null) {
            sendJson(ex, 200, result.field("status", "UNCONFIGURED").end());
            return;
        }
        result.field("source", trust.source());
        if (!readingTrust.compareAndSet(false, true)) {
            sendJson(ex, 429, result.field("status", "BUSY").end());
            return;
        }
        List<TrustObserver.Identity> nodes;
        try {
            nodes = trust.snapshot();
        } catch (IOException | InterruptedException | RuntimeException error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            sendJson(ex, 200, result.field("status", "UNAVAILABLE").end());
            return;
        } finally {
            readingTrust.set(false);
        }
        if (nodes == null) {
            sendJson(ex, 200, result.field("status", "DENIED").end());
            return;
        }
        result.field("status", "OK").name("nodes").array();
        for (var node : nodes) {
            result.object()
                    .field("id", node.id())
                    .field("decision", node.decision())
                    .field("expiresAt", node.expiresAt())
                    .end();
        }
        sendJson(ex, 200, result.end().end());
    }

    private void run(HttpExchange ex) throws IOException {
        List<Map.Entry<String, String>> form = form(ex);
        List<String> words = new ArrayList<>();
        String line = null;
        for (Map.Entry<String, String> field : form) {
            if (field.getKey().equals("w")) words.add(field.getValue());
            else if (field.getKey().equals("line")) line = field.getValue();
        }
        if (line == null && words.isEmpty()) {
            sendError(ex, 400, "Expected the words of a command (w=...) or a line (line=...)");
            return;
        }
        WebShells.Result result = line != null ? shells.terminal(line) : shells.run(words);
        sendJson(
                ex,
                200,
                new Json()
                        .object()
                        .field("code", result.code())
                        .field("output", result.output())
                        .field("errors", result.errors())
                        .field("finished", result.finished())
                        .field("prompt", line != null ? result.prompt() : shells.prompt())
                        .end());
        if (result.finished()) quit();
    }

    /** Runs {@link #quit} once, after the answer. */
    private void quit() {
        if (quitting.compareAndSet(false, true)) {
            Thread.ofPlatform().name("legio-console-quit").start(quit);
        }
    }

    // --- Files -----------------------------------------------------------------------------

    @FunctionalInterface
    private interface FileAction {
        void run() throws IOException;
    }

    /** Runs {@code action}, its file errors answered as the server's {@code /api/files} does. */
    private static void files(HttpExchange ex, FileAction action) throws IOException {
        try {
            action.run();
        } catch (NoSuchFileException e) {
            sendError(ex, 404, "No such file or directory: " + e.getMessage());
        } catch (NotDirectoryException e) {
            sendError(ex, 400, "Not a directory: " + e.getMessage());
        } catch (FileAlreadyExistsException e) {
            sendError(ex, 409, "Already exists: " + e.getMessage());
        } catch (IllegalArgumentException e) {
            sendError(ex, 400, e.getMessage());
        }
    }

    private Json explainSql(HttpExchange ex) throws IOException {
        List<Map.Entry<String, String>> form = form(ex);
        return sql.explain(first(form, "sql"), SqlStudio.Joins.of(optional(form, "joins")));
    }

    private void runSql(HttpExchange ex) throws IOException {
        List<Map.Entry<String, String>> form = form(ex);
        try {
            sendJson(ex, 200, sql.run(first(form, "sql"), SqlStudio.Joins.of(optional(form, "joins"))));
        } catch (IllegalStateException e) {
            sendError(ex, 409, e.getMessage());
        }
    }

    /** Acts on the job posted. 503 when the cluster refuses, or did not confirm: the same request can be sent again. */
    private void job(HttpExchange ex, String done, Predicate<String> action) throws IOException {
        try {
            boolean result = action.test(field(ex, "id"));
            sendJson(ex, 200, new Json().object().field(done, result).end());
        } catch (SecurityException e) {
            sendError(ex, 403, e.getMessage());
        } catch (LegioException e) {
            sendError(ex, 503, e.getMessage());
        }
    }

    /** The field {@code name} of the form posted. */
    private static String field(HttpExchange ex, String name) throws IOException {
        return first(form(ex), name);
    }

    private static String first(List<Map.Entry<String, String>> form, String name) {
        String value = optional(form, name);
        if (value == null) throw new IllegalArgumentException("Parameter " + name + " is missing");
        return value;
    }

    /** The first field {@code name}, null when absent. */
    private static String optional(List<Map.Entry<String, String>> form, String name) {
        for (Map.Entry<String, String> field : form) {
            if (field.getKey().equals(name)) return field.getValue();
        }
        return null;
    }

    private LegioFiles tree() {
        return LegioFiles.on(
                legio, System.getProperty("LEGIO_FILE_TREE", System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo")));
    }

    private static String path(HttpExchange ex) {
        return FileReports.normalize(parameter(ex, "path"));
    }

    private Json directory(String path) throws IOException {
        return FileReports.directory(tree(), path);
    }

    /** Writes the body to {@code path}, all or nothing ({@link LegioFiles#write}). */
    private void upload(HttpExchange ex, String path) throws IOException {
        if (path.isEmpty()) throw new IllegalArgumentException("Parameter path is missing");
        LegioFiles tree = tree();
        int slash = path.lastIndexOf('/');
        if (slash > 0) tree.createDirectories(path.substring(0, slash));
        long size;
        try (InputStream body = ex.getRequestBody()) {
            size = tree.write(path, body);
        }
        sendJson(
                ex,
                200,
                new Json().object().field("path", path).field("size", size).end());
    }

    // --- HTTP helpers ----------------------------------------------------------------------

    /** The query parameter's value, decoded; null when absent. */
    static String parameter(HttpExchange ex, String name) {
        String query = ex.getRequestURI().getRawQuery();
        return query == null ? null : decodeFirst(query, name);
    }

    private static String decodeFirst(String encoded, String name) {
        for (Map.Entry<String, String> pair : pairs(encoded)) {
            if (pair.getKey().equals(name)) return pair.getValue();
        }
        return null;
    }

    /** The fields of an {@code application/x-www-form-urlencoded} body, in order. */
    private static List<Map.Entry<String, String>> form(HttpExchange ex) throws IOException {
        byte[] body = ex.getRequestBody().readNBytes(MAX_FORM + 1);
        if (body.length > MAX_FORM) throw new IllegalArgumentException("Form larger than 1 MiB");
        return pairs(new String(body, StandardCharsets.US_ASCII));
    }

    private static List<Map.Entry<String, String>> pairs(String encoded) {
        List<Map.Entry<String, String>> pairs = new ArrayList<>();
        for (String pair : encoded.split("&")) {
            if (pair.isEmpty()) continue;
            int eq = pair.indexOf('=');
            String name = eq < 0 ? pair : pair.substring(0, eq);
            String value = eq < 0 ? "" : pair.substring(eq + 1);
            pairs.add(Map.entry(decode(name), decode(value)));
        }
        return pairs;
    }

    private static String decode(String text) {
        return URLDecoder.decode(text, StandardCharsets.UTF_8);
    }

    private static void sendJson(HttpExchange ex, int status, Json json) throws IOException {
        send(ex, status, json.toString().getBytes(StandardCharsets.UTF_8), "application/json; charset=utf-8");
    }

    /** {@code {"error":"..."}}, as the server's API. */
    private static void sendError(HttpExchange ex, int status, String message) throws IOException {
        ex.getRequestBody().readNBytes(MAX_FORM); // an unread body would close the connection
        sendJson(
                ex,
                status,
                new Json().object().field("error", String.valueOf(message)).end());
    }

    private static void sendText(HttpExchange ex, int status, String text) throws IOException {
        ex.getRequestBody().readNBytes(MAX_FORM);
        send(ex, status, (text + "\n").getBytes(StandardCharsets.UTF_8), "text/plain; charset=utf-8");
    }

    private static void send(HttpExchange ex, int status, byte[] bytes, String contentType) throws IOException {
        ex.getResponseHeaders().set("Content-Type", contentType);
        boolean head = ex.getRequestMethod().equals("HEAD");
        ex.sendResponseHeaders(status, head || bytes.length == 0 ? -1 : bytes.length);
        if (!head && bytes.length > 0) {
            try (OutputStream out = ex.getResponseBody()) {
                out.write(bytes);
            }
        }
    }
}
