package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.cli.LegioClient;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.files.api.LegioFiles;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The page of {@code legio-console --ui} on a real cluster, as the launcher sets it up: the console
 * is a lite member, two data members store. Its JSON API runs the shell's commands; every request
 * needs the token; the cluster view comes live; the page itself runs in a headless browser when
 * one is installed ({@link HeadlessBrowser}).
 */
class WebConsoleTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static final List<LegioNode> started = new ArrayList<>();
    private static LegioNode console;

    // A disconnected browser can stay registered until the next event. Each test owns its listener.
    private WebConsole web;
    private final CountDownLatch quit = new CountDownLatch(1);

    @BeforeAll
    static void startCluster() {
        int[] ports = TestPorts.free(3);
        String cluster = "web-" + UUID.randomUUID().toString().substring(0, 8);
        start(cluster, false, ports[0], ports).setMemberAttribute("legio.type", "Server");
        start(cluster, false, ports[1], ports);
        console = start(cluster, true, ports[2], ports);
        console.setMemberAttribute("legio.type", "Console");
        await(() -> started.stream().allMatch(l -> l.isReady() && l.members().size() == 3));
    }

    @AfterAll
    static void stopCluster() {
        started.forEach(LegioNode::shutdown);
    }

    @AfterEach
    void stopWebConsole() {
        if (web != null) web.close();
    }

    private WebConsole web() throws IOException {
        if (web == null) {
            web = WebConsole.start(
                    console, new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), quit::countDown);
        }
        return web;
    }

    @Test
    void otherMembersSeeOnlyTheBaseUrlWhileThePageIsRunning() throws Exception {
        LegioNode server = started.getFirst();
        assertNull(console.memberAttributes().get("legio.console.url"));
        WebConsole page = web();
        String url = base(page) + "/";
        assertEquals(url, console.memberAttributes().get("legio.console.url"));
        assertNull(console.memberAttributes().get("http.url"), "no server management API");
        await(() -> url.equals(consoleUrlOn(server)));
        assertEquals(401, get(url).statusCode(), "discovery does not grant a session");
        HttpResponse<String> hop = get(url + "?from=member");
        assertTrue(hop.headers().firstValue("Set-Cookie").isEmpty());
        assertFalse(hop.body().contains(page.token()));
        assertFalse(hop.body().contains(URI.create(page.url()).getQuery().substring("token=".length())));
        assertEquals(200, get(page.url()).statusCode(), "discovery did not spend the one-use link");
        page.close();
        await(() -> consoleUrlOn(server) == null);
    }

    private static String consoleUrlOn(LegioNode server) {
        return server.info().members().stream()
                .filter(m -> m.member().equals(console.localMember()))
                .findFirst()
                .orElseThrow()
                .attributes()
                .get("legio.console.url");
    }

    @Test
    void everyRequestNeedsTheToken() throws Exception {
        WebConsole page = web();
        String base = base(page);
        for (String path : List.of(
                "/",
                "/index.html",
                "/ui/console.js",
                "/ui/rolling.js",
                "/api/rolling",
                "/ui/app.css",
                "/ui/common.js",
                "/api/observatory",
                "/api/observatory/about",
                "/api/observatory/compute",
                "/api/observatory/workflows",
                "/api/observatory/jvm",
                "/api/observatory/cp",
                "/api/events",
                "/api/files")) {
            for (String token :
                    List.of("", "?token=wrong", "?token=" + page.token().substring(1))) {
                HttpResponse<String> res = HTTP.send(
                        HttpRequest.newBuilder(URI.create(base + path + token)).build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(401, res.statusCode(), path + token);
                assertEquals(
                        "Session absente ou invalide. Ouvrez le lien affiché par legio-console.\n",
                        res.body(),
                        "nothing else");
            }
        }
        for (String path : List.of("/api/run", "/api/network", "/api/rolling?action=plan", "/api/quit")) {
            HttpResponse<String> res = HTTP.send(
                    HttpRequest.newBuilder(URI.create(base + path))
                            .header(WebConsole.TOKEN_HEADER, "wrong")
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .POST(HttpRequest.BodyPublishers.ofString("w=put&w=intruder&w=k&w=v"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(401, res.statusCode(), path);
        }
        assertFalse(console.memberMap("intruder").containsKey("k"), "the command did not run");
        assertEquals(1, quit.getCount(), "the console did not quit");

        // The URL's token opens a session: a cookie, and the same page without the token.
        HttpResponse<String> opened = get(page.url());
        assertEquals(200, opened.statusCode());
        assertEquals(
                "text/html; charset=utf-8",
                opened.headers().firstValue("Content-Type").orElseThrow());
        assertEquals("no-store", opened.headers().firstValue("Cache-Control").orElseThrow());
        assertEquals(
                "no-referrer", opened.headers().firstValue("Referrer-Policy").orElseThrow());
        assertFalse(opened.body().contains(page.token()));
        assertFalse(opened.body().contains(page.url().substring(page.url().indexOf("=") + 1)));
        String setCookie = opened.headers().firstValue("Set-Cookie").orElseThrow();
        assertTrue(setCookie.contains("; HttpOnly") && setCookie.contains("; SameSite=Strict"), setCookie);
        assertFalse(setCookie.contains(page.url().substring(page.url().indexOf("=") + 1)), "not the link token");
        String cookie = setCookie.substring(0, setCookie.indexOf(';'));
        // The link token opens nothing else, and the session token never goes in a URL.
        String link = page.url().substring(page.url().indexOf("?"));
        assertEquals(401, get(base + "/ui/console.js" + link).statusCode());
        assertEquals(401, get(base + "/ui/console.js?token=" + page.token()).statusCode());
        HttpResponse<String> index = withCookie(base + "/", cookie);
        assertEquals(200, index.statusCode());
        assertEquals(
                "text/html; charset=utf-8",
                index.headers().firstValue("Content-Type").orElseThrow());
        assertEquals(
                "no-referrer", index.headers().firstValue("Referrer-Policy").orElseThrow());
        assertTrue(index.body().contains("<script src=\"/ui/console.js\"></script>"));
        assertTrue(index.body().contains("<meta name=\"legio-token\" content=\"" + page.token() + "\">"));
        assertFalse(index.body().contains("{{token}}"));
        assertFalse(index.body().contains("https://"), "no CDN: the page works offline");
        for (String file : List.of(
                "doctor.html",
                "map-explorer.js",
                "about.js",
                "app.css",
                "common.js",
                "compute-monitor.js",
                "durable-batches.js",
                "workflow-file.js",
                "workflow-monitor.js",
                "network.js",
                "flow.js",
                "observatory.js",
                "cp.js",
                "event-log.js",
                "icons.css",
                "observatory.css",
                "theme.css",
                "favicon.svg",
                "instrument-sans.woff2",
                "spline-sans-mono.woff2",
                "console.js",
                "console.css")) {
            HttpResponse<String> res = withCookie(base + "/ui/" + file, cookie);
            assertEquals(200, res.statusCode(), file);
            assertFalse(res.body().contains("https://"), file);
        }
        var picture = withCookie(base + "/ui/legionnaire.png", cookie);
        assertEquals(200, picture.statusCode());
        assertEquals("image/png", picture.headers().firstValue("Content-Type").orElseThrow());
        assertTrue(withCookie(base + "/api/observatory/about", cookie).body().contains("\"java\":\""));
        assertEquals(405, post(page, "/api/observatory/about", "").statusCode());
        assertTrue(withCookie(base + "/api/observatory", cookie).body().contains("\"heapUsed\":"));
        assertTrue(withCookie(base + "/api/observatory/diagnostic.zip", cookie)
                .body()
                .startsWith("PK"));
        assertTrue(index.body().contains("href=\"#members\""));
        assertTrue(withCookie(base + "/api/observatory/cp", cookie).body().contains("\"clusterScope\":true"));
        assertEquals(405, post(page, "/api/observatory/cp", "").statusCode());
        assertTrue(
                withCookie(base + "/api/observatory/workflows", cookie).body().contains("\"workflows\":[]"));
        var history = withCookie(base + "/api/observatory/history", cookie);
        assertEquals(200, history.statusCode());
        assertEquals("no-store", history.headers().firstValue("Cache-Control").orElseThrow());
        assertTrue(history.body().contains("\"samples\":"));
        assertEquals(404, withCookie(base + "/ui/missing.js", cookie).statusCode());
        assertEquals(405, post(page, "/", "").statusCode());
        assertEquals(405, withCookie(base + "/api/run", cookie).statusCode());
        // The cookie alone never writes: another local site's form would carry it too.
        HttpResponse<String> forged = HTTP.send(
                HttpRequest.newBuilder(URI.create(base + "/api/run"))
                        .header("Cookie", cookie)
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(HttpRequest.BodyPublishers.ofString("w=put&w=intruder&w=k&w=v"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(401, forged.statusCode());
        String peer = started.getFirst().localMember().uuid();
        var probe = HttpRequest.newBuilder(URI.create(base + "/api/network?peers=" + peer))
                .header("Cookie", cookie)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        assertEquals(401, HTTP.send(probe, HttpResponse.BodyHandlers.ofString()).statusCode());
        assertFalse(console.memberMap("intruder").containsKey("k"), "the command did not run");
    }

    @Test
    void theLinkOpensOneSessionAndNeverTravelsInACommandLine() throws Exception {
        WebConsole page = web();
        String link = page.url().substring(page.url().indexOf("?token=") + "?token=".length());
        Path opener = page.opener();
        for (String os : List.of("Linux", "Mac OS X", "Windows 11")) {
            var command = WebConsole.browserCommand(os, opener);
            assertTrue(command.stream().noneMatch(arg -> arg.contains(link)), os + ": " + command);
            assertEquals(opener.toAbsolutePath().toString(), command.getLast(), os);
        }
        if (opener.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            assertEquals(
                    "rw-------",
                    java.nio.file.attribute.PosixFilePermissions.toString(
                            java.nio.file.Files.getPosixFilePermissions(opener)));
            assertEquals(
                    "rwx------",
                    java.nio.file.attribute.PosixFilePermissions.toString(
                            java.nio.file.Files.getPosixFilePermissions(opener.getParent())));
        }
        assertTrue(java.nio.file.Files.readString(opener).contains(page.url()));

        HttpResponse<String> first = get(page.url());
        assertEquals(200, first.statusCode());
        assertFalse(java.nio.file.Files.exists(opener), "the opening page is gone once the link is used");
        String cookie = first.headers().firstValue("Set-Cookie").orElseThrow();
        cookie = cookie.substring(0, cookie.indexOf(';'));
        // Another user who read the link gets nothing.
        HttpResponse<String> again = get(page.url());
        assertEquals(401, again.statusCode());
        assertTrue(again.body().contains("déjà été utilisé"), again.body());
        assertTrue(again.headers().firstValue("Set-Cookie").isEmpty());
        // The browser that holds the session may reload the URL.
        assertEquals(200, withCookie(page.url(), cookie).statusCode());
    }

    @Test
    void formsDoNotInheritSelectionsFromPreviousRequests() throws Exception {
        WebConsole page = web();
        String tree = System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo");
        String other = "other-" + UUID.randomUUID();
        String file = "invoice-" + UUID.randomUUID();
        for (String name : List.of(tree, other)) {
            LegioFiles.on(console, name).write(file, new java.io.ByteArrayInputStream(new byte[] {1}));
        }
        terminal(page, "use cities");
        assertEquals("0", field(run(page, "use", "files", other), "code"));
        assertEquals("0", field(run(page, "rm", file), "code"));
        assertTrue(LegioFiles.on(console, other).exists(file));
        assertFalse(LegioFiles.on(console, tree).exists(file));

        assertEquals("0", field(run(page, "use", "other-map"), "code"));
        assertEquals("2", field(run(page, "put", "key", "value"), "code"));
        assertFalse(console.memberMap("other-map").containsKey("key"));
        assertEquals("0", field(terminal(page, "put key value"), "code"));
        assertEquals("value", console.memberMap("cities").get("key"));
    }

    @Test
    void commandsRunThroughTheShellAndItsSharedCommands() throws Exception {
        WebConsole page = web();
        assertEquals(
                Map.of("code", "0", "output", "", "errors", ""), result(run(page, "put", "cities", "FR", "Paris")));
        // Words are not split again: a value keeps its spaces and quotes.
        run(page, "put", "cities", "US", "New \"Big\" York");
        assertEquals(
                "New \"Big\" York", console.<String, String>memberMap("cities").get("US"));
        LegioClient client = new EmbeddedClient(console);
        assertEquals(
                io.fginc.legio.operations.MapLines.page(
                        client.services()
                                .observe()
                                .page(
                                        "cities",
                                        io.fginc.legio.api.Observation.MapKind.PARTITIONED,
                                        io.fginc.legio.api.Observation.Columns.ENTRIES,
                                        "",
                                        0,
                                        50),
                        true),
                field(run(page, "list", "cities", "--json"), "output"),
                "the document of list --json");
        assertEquals(Map.of("code", "1", "output", "", "errors", ""), result(run(page, "get", "cities", "XX")));
        assertEquals(
                "false",
                field(run(page, "putIfAbsent", "cities", "FR", "Lyon"), "output"),
                "a conditional write, as in the shell");
        String unknown = run(page, "frobnicate");
        assertEquals("2", field(unknown, "code"));
        assertTrue(field(unknown, "errors").contains("unknown command: frobnicate"), unknown);

        // The terminal: typed lines, quoted as in the shell, and a session of its own.
        assertEquals("2", field(terminal(page, "--json watch cities"), "code"));
        assertEquals("2", field(run(page, "subscribe", "news"), "code"));
        String used = terminal(page, "use cities");
        assertEquals("legio:cities> ", field(used, "prompt"));
        terminal(page, "put DE \"Berlin Mitte\"");
        assertEquals("Berlin Mitte", field(terminal(page, "get DE"), "output"));
        assertEquals("legio:cities> ", field(run(page, "use", "elsewhere"), "prompt"), "the forms have their own");
        String help = field(terminal(page, "help"), "output");
        assertTrue(help.contains("fill") && help.contains("upload") && help.contains("members"), help);

        // The console's own commands: compute, cluster.
        String filled = field(run(page, "fill", "500"), "output");
        assertTrue(filled.startsWith("500 orders written to map orders"), filled);
        String total = field(run(page, "total"), "output");
        assertTrue(total.startsWith("total: 500 orders, "), total);
        assertTrue(total.contains("computed on 2 data members"), "not on the lite console: " + total);
        String nodes = field(run(page, "nodes"), "output");
        assertEquals(
                2, nodes.lines().filter(line -> line.contains("primary for")).count(), nodes);
        assertFalse(nodes.contains("(this node)"), nodes);
        String members = field(run(page, "members"), "output");
        assertTrue(members.contains(console.localMember() + " (this node)"), members);
        String info = field(run(page, "info", "--json"), "output");
        assertTrue(info.startsWith("{\"cluster\":"), info);
    }

    @Test
    void localFilePageRetainsSpacesAtBothEndsOfTheName() throws Exception {
        WebConsole page = web();
        String path = "/api/files/content?path=" + encode("/ report /");
        var upload = HttpRequest.newBuilder(URI.create(base(page) + path))
                .header(WebConsole.TOKEN_HEADER, page.token())
                .PUT(HttpRequest.BodyPublishers.ofString("exact"))
                .build();
        var response = HTTP.send(upload, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        assertEquals("{\"path\":\" report \",\"size\":5}", response.body());
        assertEquals(
                "exact",
                api(page, "/api/files/content?path=" + encode(" report ")).body());
        assertEquals(404, api(page, "/api/files/content?path=report").statusCode());
    }

    @Test
    void filesAreListedUploadedAndDownloaded() throws Exception {
        WebConsole page = web();
        byte[] content = new byte[300_000];
        new Random(229).nextBytes(content);
        HttpResponse<String> uploaded = HTTP.send(
                HttpRequest.newBuilder(URI.create(base(page) + "/api/files/content?path=" + encode("web/été 1.bin")))
                        .header(WebConsole.TOKEN_HEADER, page.token())
                        .PUT(HttpRequest.BodyPublishers.ofByteArray(content))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, uploaded.statusCode(), uploaded.body());
        assertEquals("{\"path\":\"web/été 1.bin\",\"size\":300000}", uploaded.body());
        assertArrayEquals(
                content,
                LegioFiles.on(console, System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo"))
                        .newInputStream("web/été 1.bin")
                        .readAllBytes());

        String listing = api(page, "/api/files?path=web").body();
        assertTrue(
                listing.startsWith("{\"tree\":\"demo\",\"path\":\"web\",\"entries\":[{\"name\":\"été 1.bin\","
                        + "\"path\":\"web/été 1.bin\",\"directory\":false,\"size\":300000,\"modified\":"),
                listing);
        assertTrue(api(page, "/api/files").body().contains("{\"name\":\"web\",\"path\":\"web\",\"directory\":true"));

        HttpResponse<byte[]> download = HTTP.send(
                HttpRequest.newBuilder(URI.create(base(page) + "/api/files/content?path=" + encode("web/été 1.bin")))
                        .header(WebConsole.TOKEN_HEADER, page.token())
                        .build(),
                HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(200, download.statusCode());
        assertArrayEquals(content, download.body());
        assertEquals(
                "attachment; filename*=UTF-8''%C3%A9t%C3%A9%201.bin",
                download.headers().firstValue("Content-Disposition").orElseThrow());

        // The file commands of the shell: mkdir, mv, cat, rm.
        run(page, "mkdir", "web/notes");
        HTTP.send(
                HttpRequest.newBuilder(URI.create(base(page) + "/api/files/content?path=web/notes/a.txt"))
                        .header(WebConsole.TOKEN_HEADER, page.token())
                        .PUT(HttpRequest.BodyPublishers.ofString("bonjour\n"))
                        .build(),
                HttpResponse.BodyHandlers.discarding());
        run(page, "mv", "web/notes/a.txt", "web/notes/b.txt");
        assertEquals("bonjour", field(run(page, "cat", "web/notes/b.txt"), "output"));
        run(page, "rm", "web/notes/b.txt");
        assertTrue(api(page, "/api/files?path=web/notes").body().endsWith("\"entries\":[]}"));

        assertEquals(404, api(page, "/api/files?path=nothing").statusCode());
        assertEquals(
                400, api(page, "/api/files?path=" + encode("web/été 1.bin")).statusCode());
        assertEquals(404, api(page, "/api/files/content?path=nothing").statusCode());
        assertTrue(api(page, "/api/files/content?path=nothing").body().startsWith("{\"error\":"));
    }

    @Test
    void theClusterViewIsPushedLiveAndWhenItChanges() throws Exception {
        WebConsole page = web();
        for (var app : console.applications().list()) console.applications().undeploy(app.id());
        HttpResponse<InputStream> stream = HTTP.send(
                HttpRequest.newBuilder(URI.create(base(page) + "/api/events"))
                        .header(WebConsole.TOKEN_HEADER, page.token())
                        .build(),
                HttpResponse.BodyHandlers.ofInputStream());
        assertEquals(200, stream.statusCode());
        assertEquals(
                "text/event-stream; charset=utf-8",
                stream.headers().firstValue("Content-Type").orElseThrow());
        try (BufferedReader events = new BufferedReader(new InputStreamReader(stream.body(), StandardCharsets.UTF_8))) {
            // First the current state, both documents, as info --json and apps --json print them.
            assertEquals("event: info", events.readLine());
            String info = events.readLine();
            assertTrue(info.startsWith("data: {\"cluster\":"), info);
            assertTrue(
                    info.contains("\"localMember\":\"" + console.localMember().uuid() + "\""), info);
            assertEquals("", events.readLine());
            assertEquals("event: apps", events.readLine());
            assertEquals("data: {\"applications\":[]}", events.readLine());
            assertEquals(1, page.livePages());

            // A change is pushed: the compute commands deploy the console's tasks.
            run(page, "nodes");
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            String line;
            do {
                line = events.readLine();
                if (line == null || System.nanoTime() > deadline) fail("no apps event with the console's tasks");
            } while (!(line.startsWith("data: {\"applications\":") && line.contains("\"id\":\"legio-console-")));
        }
    }

    @Test
    void formWordsKeepWhatIsTypedAfterTheSeparator() throws Exception {
        // The words each form of the page sends: command, generated options, "--", what was typed.
        WebConsole page = web();
        String map = "-x";
        var entries = console.<String, String>memberMap(map);
        assertEquals(
                "0", field(run(page, "put", "--ttl=120", "--consistency=ONE", "--", map, "--help", "-42"), "code"));
        assertEquals("-42", entries.get("--help"));
        assertEquals("-42", field(run(page, "get", "--consistency=ONE", "--", map, "--help"), "output"));
        assertEquals("true", field(run(page, "contains", "--", map, "--help"), "output"));
        assertEquals("true", field(run(page, "putIfAbsent", "--", map, "-x", "--help"), "output"));
        assertEquals("true", field(run(page, "replace", "--", map, "-x", "-y"), "output"));
        assertEquals("-y", entries.get("-x"));
        assertEquals("true", field(run(page, "putIfAbsent", "--", map, "--", "--version"), "output"));
        assertEquals("--version", entries.get("--"));
        String listed = run(page, "list", "--offset=0", "--limit=50", "--json", "--", map, "--h");
        assertEquals("0", field(listed, "code"), listed);
        assertTrue(field(listed, "output").contains("\"key\":\"--help\""), listed);
        assertFalse(field(listed, "output").contains("\"key\":\"-x\""), listed);
        assertEquals("0", field(run(page, "stats", "--json", "--", map), "code"));
        assertEquals("0", field(run(page, "del", "--", map, "-x"), "code"));
        assertFalse(entries.containsKey("-x"));

        // Structures.
        assertEquals("-42", field(run(page, "counter", "add", "--", "-c", "-42"), "output"));
        assertEquals("-42", field(run(page, "counter", "get", "--", "-c"), "output"));
        String delta = run(page, "counter", "add", "--", "-c", "--help");
        assertEquals("2", field(delta, "code"));
        assertTrue(field(delta, "errors").contains("counter add expects a signed integer"), delta);
        assertEquals("0", field(run(page, "set", "add", "--", "--help", "-x"), "code"));
        assertEquals("0", field(run(page, "set", "add", "--", "--help", "-42"), "code"));
        assertEquals("0", field(run(page, "set", "remove", "--", "--help", "-x"), "code"));
        String set = field(run(page, "set", "list", "--", "--help"), "output");
        assertTrue(set.contains("-42") && !set.contains("-x"), set);
        assertEquals("0", field(run(page, "queue", "offer", "--capacity=4", "--", "-q", "--help"), "code"));
        assertEquals("0", field(run(page, "queue", "offer", "--capacity=4", "--", "-q", "-x"), "code"));
        assertEquals("--help", field(run(page, "queue", "peek", "--capacity=4", "--", "-q"), "output"));
        assertEquals("2", field(run(page, "queue", "size", "--capacity=4", "--", "-q"), "output"));
        assertEquals("--help", field(run(page, "queue", "poll", "--capacity=4", "--wait=1", "--", "-q"), "output"));
        assertEquals("-x", field(run(page, "queue", "poll", "--capacity=4", "--", "-q"), "output"));
        assertEquals("0", field(run(page, "topic", "publish", "--capacity=4", "--", "-t", "--help"), "code"));

        // The console's own commands (picocli).
        String where = field(run(page, "where", "--", map, "--help"), "output");
        assertTrue(where.startsWith("--help is on ") && where.contains("value = -42"), where);
        assertEquals("0", field(run(page, "nodes", "--", map), "code"));
        String top = run(page, "top", "--", "-42");
        assertTrue(field(top, "errors").contains("<n> must be at least 1"), top);
        String fill = run(page, "fill", "--seed=2026", "--", "-42");
        assertTrue(field(fill, "errors").contains("<count> must be at least 1"), fill);
        String notANumber = run(page, "top", "--", "--help");
        assertTrue(field(notANumber, "errors").contains("'--help'"), notANumber);
        String undeploy = run(page, "undeploy", "--", "-x");
        assertFalse(field(undeploy, "errors").contains("option"), undeploy);

        // Files.
        assertEquals("0", field(run(page, "mkdir", "--", "-d"), "code"));
        assertEquals("0", field(run(page, "mkdir", "--", "-d/--help"), "code"));
        LegioFiles.on(console, System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo"))
                .write("-d/-f", new java.io.ByteArrayInputStream("tiret".getBytes()));
        assertEquals("tiret", field(run(page, "cat", "--", "-d/-f"), "output"));
        assertEquals("0", field(run(page, "mv", "--", "-d/-f", "-d/-x"), "code"));
        assertEquals("tiret", field(run(page, "cat", "--", "-d/-x"), "output"));
        assertEquals("0", field(run(page, "rm", "--", "-d/-x"), "code"));
        assertEquals("0", field(run(page, "rm", "--", "-d/--help"), "code"));
        assertEquals("0", field(run(page, "rm", "--", "-d"), "code"));

        assertEquals("0", field(run(page, "clear", "--", map), "code"));
        assertEquals(0, entries.size());
    }

    @Test
    void wordsWithTheirOptionsFirstRunAsTyped() throws Exception {
        // POST /api/run takes the words of any command line, options anywhere, as the shell does.
        WebConsole page = web();
        assertEquals("0", field(run(page, "put", "--ttl", "5", "pm", "k", "v"), "code"));
        assertEquals("v", console.<String, String>memberMap("pm").get("k"));
        assertEquals("v", field(run(page, "get", "--consistency", "ONE", "pm", "k"), "output"));
        assertEquals("v", field(run(page, "get", "pm", "k", "--consistency", "ONE"), "output"));
        assertTrue(field(run(page, "put", "--help"), "output").contains("Store a value"));
        assertTrue(field(terminal(page, "put --help"), "output").contains("Store a value"));
        // Typed in the terminal, a word starting with - is an option until "--".
        String negative = terminal(page, "put pm k -42");
        assertEquals("2", field(negative, "code"));
        assertTrue(field(negative, "errors").contains("unknown option -42"), negative);
        assertEquals("0", field(terminal(page, "put pm k -- -42"), "code"));
        assertEquals("-42", console.<String, String>memberMap("pm").get("k"));
    }

    @Test
    void quittingFromThePageLeavesOnce() throws Exception {
        int[] ports = TestPorts.free(1);
        LegioNode node = start("web-console-quit-" + UUID.randomUUID(), false, ports[0], ports);
        AtomicInteger quits = new AtomicInteger();
        try (WebConsole page = WebConsole.start(node, new InetSocketAddress("127.0.0.1", 0), quits::incrementAndGet)) {
            assertEquals("{\"finished\":true}", post(page, "/api/quit", "").body());
            await(() -> quits.get() == 1);
            // quit typed in the terminal asks the same, and the console quits once only.
            assertEquals("true", field(post(page, "/api/run", "line=quit").body(), "finished"));
            Thread.sleep(300);
            assertEquals(1, quits.get());
        }
        AtomicInteger exits = new AtomicInteger();
        try (WebConsole page = WebConsole.start(node, new InetSocketAddress("127.0.0.1", 0), exits::incrementAndGet)) {
            assertEquals("true", field(post(page, "/api/run", "w=exit").body(), "finished"));
            await(() -> exits.get() == 1);
        }
    }

    @Test
    void optionsOfTheLauncher() throws Exception {
        assertNull(WebOptions.parse(List.of()));
        assertNull(WebOptions.parse(List.of("info", "--ui")));
        WebOptions defaults = WebOptions.parse(List.of("--ui"));
        assertEquals(new WebOptions(0, InetAddress.getLoopbackAddress(), true), defaults);
        WebOptions all = WebOptions.parse(List.of("--ui", "--ui-port", "8099", "--ui-bind=0.0.0.0", "--no-browser"));
        assertEquals(new WebOptions(8099, InetAddress.getByName("0.0.0.0"), false), all);
        for (List<String> bad : List.of(
                List.of("--ui", "--port", "1"),
                List.of("--ui", "--ui-port"),
                List.of("--ui", "--ui-port", "70000"),
                List.of("--ui", "--ui-port=x"),
                List.of("--ui", "--data=true"),
                List.of("--ui", "shell"))) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> WebOptions.parse(bad));
            assertTrue(e.getMessage().contains("--ui") || e.getMessage().contains("usage"), e.getMessage());
        }

        // Bound beyond the loopback interface: said, and the URL still opens here.
        try (WebConsole page = WebConsole.start(console, new InetSocketAddress("0.0.0.0", 0), () -> {})) {
            assertFalse(page.loopback());
            assertTrue(page.url().startsWith("http://127.0.0.1:"), page.url());
            assertEquals(200, get(page.url()).statusCode());
        }
        List<String> lines = new ArrayList<>();
        List<String> errors = new ArrayList<>();
        WebOptions open = new WebOptions(0, InetAddress.getByName("0.0.0.0"), false);
        try (WebConsole page =
                WebConsole.open(console, open, new ConsoleOutput(lines::add, errors::add, false), () -> {})) {
            assertEquals(List.of("Web console: " + page.url()), lines);
            assertEquals(1, errors.size(), errors.toString());
            assertTrue(errors.getFirst().startsWith("Warning: the web console listens on every network interface"));
        }
    }

    @Test
    void logFiltersAndHistoryAreExclusiveWithLivePolling(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("logs"))) {
            browser.navigate(web().url());
            browser.navigate(base(web()) + "/#logs");
            browser.await("!!document.querySelector('.log-lines')", "true"::equals);
            browser.eval("""
                    (() => {
                      const original = window.fetch;
                      window.fetch = (url, init) => url === '/api/run'
                        ? Promise.resolve(Response.json({code: 3, errors:
                            "log failed: IOException: Set LEGIO_TOKEN_FILE to the operator token file"}))
                        : original(url, init);
                      document.querySelector('.log-lines').parentNode.querySelector('form').requestSubmit();
                    })()
                    """);
            browser.await(
                    "document.querySelector('.log-lines').parentNode.querySelector('.error[role=alert]')?.innerText",
                    text -> text.contains("Accès refusé")
                            && text.contains("LEGIO_TOKEN_FILE")
                            && !text.contains("IOException"));
            browser.eval(
                    "document.querySelector('.log-lines').parentNode.querySelector('input[type=checkbox]').click()");
            assertEquals("false", browser.eval("document.querySelector('input[type=datetime-local]').disabled"));
            assertEquals(
                    "true",
                    browser.eval(
                            "document.querySelector('.log-lines').parentNode.querySelectorAll('input[type=checkbox]')[1].disabled"));
        }
    }

    @Test
    void failuresOfTheServerAndTheConnectionHaveDifferentMessages(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("errors"));
                var server = io.fginc.legio.server.HttpApi.local(started.getFirst())) {
            browser.navigate("http://127.0.0.1:" + server.port() + "/#datasets");
            browser.await("!!document.querySelector('.job-search')", "true"::equals);
            browser.eval("""
                    (() => {
                      const original = window.fetch;
                      window.code = 403;
                      window.fetch = (url, init) => {
                        if (url === '/api/datasets/jobs') return Promise.resolve(
                          Response.json({error: 'Internal details'}, {status: window.code}));
                        if (url.startsWith('/info') && window.offline) throw new TypeError('Failed to fetch');
                        return original(url, init);
                      };
                      tick();
                    })()
                    """);
            String error = "document.querySelector('#view .empty .error')?.innerText";
            browser.await(error, "Accès refusé. Vérifiez vos droits."::equals);
            browser.eval("(window.code = 500, tick())");
            browser.await(error, "Erreur du serveur (HTTP 500)."::equals);
            browser.eval("(window.offline = true, tick())");
            String notice = browser.await(
                    "document.querySelector('#view').innerText", text -> text.contains("Données figées depuis"));
            assertTrue(notice.contains("Nœud injoignable"), notice);
            assertFalse(notice.contains("Failed to fetch") || notice.contains("Internal details"), notice);
        }
    }

    @Test
    void filtersWorkerAttemptsInBothWebApplications(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        var node = started.getFirst();
        node.executor().broadcast(ctx -> 7).values().forEach(java.util.concurrent.CompletableFuture::join);
        var job = Datasets.on(node).range(0, 100, 4).countTracked();
        assertEquals(100L, job.result().get(15, TimeUnit.SECONDS));
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("compute"));
                var server = io.fginc.legio.server.HttpApi.local(node)) {
            browser.navigate(web().url());
            for (String root : List.of(base(web()), "http://127.0.0.1:" + server.port())) {
                browser.navigate(root + "/#tasks");
                browser.await(
                        "document.querySelector('.compute-monitor')?.innerText.includes('Diffusion')", "true"::equals);
                browser.eval(
                        "[...document.querySelectorAll('.compute-monitor tbody button')].find(b => b.innerText.includes('Diffusion')).click()");
                browser.await("document.querySelectorAll('.compute-monitor tbody tr').length", "2"::equals);
                assertTrue(browser.eval("document.querySelector('.compute-monitor').innerText")
                        .contains("Tas alloué"));
                browser.navigate(root + "/#tasks/" + job.id());
                browser.await(
                        "document.querySelector('.compute-monitor tbody')?.innerText.includes('Étape 0')",
                        "true"::equals);
                assertEquals(
                        "false",
                        browser.eval(
                                "document.querySelector('.compute-monitor tbody').innerText.includes('Diffusion')"));
            }
        }
    }

    @Test
    void reconnectsToPublishedActionsThroughAFreshBrowser(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        var node = started.getFirst();
        var shared = Datasets.on(node)
                .publishing(new io.fginc.legio.dataset.api.DatasetJob.Access(
                        Duration.ofMinutes(5),
                        java.util.Set.of(console.localMember().uuid()),
                        java.util.Set.of()));
        var job = shared.range(0, 123, 2).countTracked();
        assertEquals(123L, job.result().get(15, TimeUnit.SECONDS));
        var restricted = Datasets.on(node)
                .publishing(new io.fginc.legio.dataset.api.DatasetJob.Access(
                        Duration.ofMinutes(5), java.util.Set.of(), java.util.Set.of()))
                .range(0, 987, 2)
                .countTracked();
        assertEquals(987L, restricted.result().get(15, TimeUnit.SECONDS));
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("first"))) {
            browser.navigate(web().url());
            browser.navigate(base(web()) + "/#datasets");
            browser.await("!!document.querySelector('.job-search')", "true"::equals);
            browser.eval("(document.querySelector('.job-search input').value='" + job.id()
                    + "',document.querySelector('.job-search').requestSubmit())");
            browser.await("location.hash", ("#datasets/" + job.id())::equals);
            browser.await("!!document.querySelector('.read-result')", "true"::equals);
            browser.await(
                    "document.querySelector('.job-events')?.innerText.includes('Aucun événement conservé')",
                    "true"::equals);
            assertEquals("false", browser.eval("!!document.querySelector('.job-result')"));
            browser.eval("document.querySelector('.read-result').click()");
            browser.await("document.querySelector('.job-result pre')?.textContent", "123"::equals);
            browser.navigate(base(web()) + "/#datasets/" + restricted.id());
            browser.await("document.querySelector('.job-search input')?.value", restricted.id()::equals);
            browser.eval("document.querySelector('.read-result').click()");
            browser.await("document.body.innerText.includes('ne peut pas lire le résultat')", "true"::equals);
            assertEquals("false", browser.eval("!!document.querySelector('.job-result pre')"));
        }
        try (var server = io.fginc.legio.server.HttpApi.local(node);
                var browser = HeadlessBrowser.start(executable.get(), dir.resolve("second"))) {
            browser.navigate("http://127.0.0.1:" + server.port() + "/#datasets/" + job.id());
            browser.await("!!document.querySelector('.stage-table')", "true"::equals);
            browser.eval("document.querySelector('.read-result').click()");
            browser.await("document.querySelector('.job-result pre')?.textContent", "123"::equals);
            browser.navigate("http://127.0.0.1:" + server.port() + "/#datasets/forgotten");
            browser.await("document.querySelector('.job-search input')?.value", "forgotten"::equals);
            browser.eval("document.querySelector('.read-result').click()");
            browser.await("document.querySelector('.job-result')?.innerText.includes('non conservé')", "true"::equals);
        }
    }

    @Test
    void bothPagesKeepRefreshingAroundTheFieldInUse(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        var node = started.getFirst();
        var rows = node.<String, String>memberMap("field-in-use");
        rows.put("k0", "v");
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"));
                var server = io.fginc.legio.server.HttpApi.local(node)) {
            browser.navigate(web().url());
            String local = "http://127.0.0.1:" + server.port();
            for (String root : List.of(local, base(web()))) {
                // A list keeps the focus once a value is chosen, and stays open while the page is drawn again.
                browser.navigate(root + "/#cluster");
                browser.await("!!document.querySelector('#measure')", "true"::equals);
                browser.eval("""
                        (() => {
                          const measure = document.querySelector('#measure');
                          measure.value = 'read.rate';
                          measure.dispatchEvent(new Event('change'));
                          document.querySelector('#traffic-filter').click();
                        })()
                        """);
                use(browser, "#traffic-source");
                browser.eval("""
                        (() => {
                          window.field.value = 'http';
                          window.field.dispatchEvent(new Event('change'));
                        })()
                        """);
                String entries = "document.querySelectorAll('.kpis b')[3].textContent";
                String before = browser.eval(entries);
                rows.put(UUID.randomUUID().toString(), "v");
                browser.await(entries, text -> !text.equals(before));
                assertEquals("true http", browser.eval(inUse("window.field.value")));

                // The text and the caret stay, and the typing goes on.
                browser.navigate(root + "/#partitions");
                browser.await("!!document.querySelector('#partition-id')", "true"::equals);
                use(browser, "#partition-id");
                browser.call("Input.insertText", "{\"text\":\"20\"}");
                browser.eval("window.field.setSelectionRange(1, 1)");
                redrawn(browser, ".pgrid");
                browser.call("Input.insertText", "{\"text\":\"1\"}");
                browser.await("document.querySelector('.pgrid .cell:only-child')?.id", "partition-210"::equals);
                assertEquals(
                        "true 210 2", browser.eval(inUse("window.field.value + ' ' + window.field.selectionStart")));

                browser.navigate(root + "/#datasets");
                browser.await("!!document.querySelector('.job-search')", "true"::equals);
                use(browser, ".job-search input");
                browser.call("Input.insertText", "{\"text\":\"draft\"}");
                var job = Datasets.on(node).range(0, 100, 2).countTracked();
                assertEquals(100L, job.result().get(15, TimeUnit.SECONDS));
                browser.await(
                        "[...document.querySelectorAll('.job-name a')].some(a => a.title === '" + job.id() + "')",
                        "true"::equals);
                assertEquals("true draft", browser.eval(inUse("window.field.value")));
            }

            browser.navigate(local + "/#maps/field-in-use");
            browser.await("!!document.querySelector('.map-entries tbody')", "true"::equals);
            use(browser, ".map-entries input");
            browser.call("Input.insertText", "{\"text\":\"k\"}");
            redrawn(browser, ".conf");
            assertEquals("true k", browser.eval(inUse("window.field.value")));

            browser.navigate(local + "/#streams");
            browser.await("!!document.querySelector('main .flow-form input')", "true"::equals);
            use(browser, "main .flow-form input");
            browser.call("Input.insertText", "{\"text\":\"orders\"}");
            redrawn(browser, "main section p");
            assertEquals("true orders", browser.eval(inUse("window.field.value")));
        }
    }

    @Test
    void theKeyboardKeepsItsPlaceWhileThePageIsDrawnAgain(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        var node = started.getFirst();
        var rows = node.<String, String>memberMap("keyboard");
        for (String key : List.of("k1", "k2", "k3")) rows.put(key, "v");
        String screenshots = System.getenv("LEGIO_TEST_SCREENSHOTS");
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"));
                var server = io.fginc.legio.server.HttpApi.local(node)) {
            browser.navigate(web().url());
            for (String root : List.of("http://127.0.0.1:" + server.port(), base(web()))) {
                // A link whose text changes at each refresh.
                browser.navigate(root + "/#cluster");
                browser.await("document.querySelectorAll('.kpis a').length", "4"::equals);
                use(browser, ".kpis a[href=\"#maps\"]");
                redrawn(browser, ".kpis");
                assertEquals("true", browser.eval("document.activeElement.matches('.kpis a[href=\"#maps\"]')"));

                // The grid is one stop: the arrows move inside, Tab comes back to the last cell.
                browser.navigate(root + "/#partitions");
                browser.await("document.querySelectorAll('.pgrid .cell').length", "271"::equals);
                String stops = "[...document.querySelectorAll('.pgrid [tabindex=\"0\"]')].map(c => c.id).join()";
                String active = "document.activeElement.id";
                assertEquals("partition-0", browser.eval(stops));
                use(browser, "#partition-0");
                int columns = Integer.parseInt(browser.eval(
                        "getComputedStyle(document.querySelector('.pgrid')).gridTemplateColumns.split(' ').length"));
                press(browser, "ArrowRight", 39, 0);
                press(browser, "ArrowDown", 40, 0);
                String cell = "partition-" + (1 + columns);
                assertEquals(cell, browser.eval(active));
                redrawn(browser, ".pgrid");
                assertEquals(cell, browser.eval(active));
                assertEquals(cell, browser.eval(stops));
                screenshot(
                        browser,
                        screenshots,
                        root.endsWith(":" + server.port()) ? "grid-focus-server" : "grid-focus-console");
                press(browser, "Tab", 9, 8);
                assertEquals("partition-numbers", browser.eval(active));
                press(browser, "Tab", 9, 0);
                assertEquals(cell, browser.eval(active));
                press(browser, "End", 35, 0);
                assertEquals("partition-270", browser.eval(active));
                browser.eval("document.activeElement.click()");
                assertEquals(
                        "true partition-270",
                        browser.eval("!!document.querySelector('#body > aside') + ' ' + document.activeElement.id"));
                browser.eval("document.activeElement.click()");

                // Enter on an entry draws the table again around it.
                browser.navigate(root + "/#maps/keyboard");
                browser.await("document.querySelectorAll('.map-entries tbody tr').length", "3"::equals);
                String second =
                        browser.eval("document.querySelectorAll('.map-entries tbody td:first-child')[1].innerText");
                use(browser, ".map-entries tbody tr:nth-child(2)");
                press(browser, "Enter", 13, 0);
                assertEquals(
                        "true " + second,
                        browser.eval("document.activeElement.matches('tr.selected') + ' '"
                                + " + document.activeElement.cells?.[0].innerText"));
            }
            // A button found in several rows: the focus follows its row, and goes nowhere when the row has left.
            assertEquals("b,b,none", browser.eval("""
                    (() => {
                      const box = document.querySelector('#body').appendChild(h('div'));
                      const draw = (...names) => box.replaceChildren(h('table', {}, names.map(name =>
                        h('tr', {}, h('td', {}, name), h('td', {}, h('button', {}, 'Retirer'))))));
                      draw('a', 'b');
                      box.querySelectorAll('button')[1].focus();
                      const found = [['a', 'b'], ['new', 'a', 'b'], ['new', 'a']].map(names => {
                        const refocus = heldFocus(box);
                        draw(...names);
                        refocus();
                        return document.activeElement.closest('tr')?.cells[0].innerText ?? 'none';
                      });
                      box.remove();
                      return found.join();
                    })()"""));
        }
    }

    /** Puts the focus in the field that selector finds and remembers it. */
    private static void use(HeadlessBrowser browser, String selector) {
        browser.eval("(window.field = document.querySelector('" + selector + "')).focus()");
    }

    /** Whether the page still shows the remembered field, focused, then the value of expression. */
    private static String inUse(String expression) {
        return "(document.activeElement === window.field) + ' ' + " + expression;
    }

    /** Waits until the page has replaced the element that selector finds. */
    private static void redrawn(HeadlessBrowser browser, String selector) throws InterruptedException {
        browser.eval("window.drawn = document.querySelector('" + selector + "')");
        browser.await("window.drawn.isConnected", "false"::equals);
    }

    @Test
    void serverLinksBackToTheLiteConsoleSession(@TempDir Path dir) throws Exception {
        Optional<Path> executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "no Chrome, Chromium or Edge found");
        WebConsole page = web();
        try (io.fginc.legio.server.HttpApi server = io.fginc.legio.server.HttpApi.local(started.getFirst());
                HeadlessBrowser browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"))) {
            browser.navigate(page.url());
            String target = base(page) + "/#members";
            for (String host : List.of("127.0.0.1", "localhost")) {
                browser.navigate("http://" + host + ":" + server.port() + "/#members");
                String link = base(page) + (host.equals("localhost") ? "/?from=member" : "/");
                browser.await("document.querySelector('.member-table a.console')?.href", (link + "#members")::equals);
                assertEquals(link, browser.eval("document.querySelector('#nodes option:nth-child(2)').value"));
                browser.eval("document.querySelector('.member-table').scrollIntoView({block:'center'})");
                screenshot(browser, System.getenv("LEGIO_TEST_SCREENSHOTS"), "member-link");
                browser.eval("document.querySelector('.member-table a.console').click()");
                browser.await("location.href", target::equals);
                browser.await("document.querySelector('.member-table')?.innerText.includes('ce nœud')", "true"::equals);
                browser.navigate("http://" + host + ":" + server.port() + "/#network");
                browser.await("document.querySelector('.net-peer a.console')?.href", (link + "#network")::equals);
            }
            page.close();
            browser.navigate(server.url() + "#members");
            browser.await(
                    "document.querySelector('.member-table')?.innerText.includes('Web indisponible')", "true"::equals);
            assertEquals("0", browser.eval("document.querySelectorAll('.member-table a.console').length"));
            assertEquals("true", browser.eval("document.getElementById('nodes').hidden"));
            browser.navigate(server.url() + "#network");
            browser.await("document.querySelectorAll('.net-peer').length", "2"::equals);
            assertEquals("0", browser.eval("document.querySelectorAll('.net-peer a.console').length"));
        }
    }

    @Test
    void thePageRunsInAHeadlessBrowser(@TempDir Path dir) throws Exception {
        Optional<Path> executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(
                executable.isPresent(),
                "no Chrome, Chromium or Edge found; set " + HeadlessBrowser.BROWSER_VARIABLE + " to run this test");
        WebConsole page = web();
        // The server API of an earlier test has stopped: wait until the console no longer knows its address.
        await(() -> console.info().members().stream()
                .noneMatch(m -> m.attributes().containsKey(io.fginc.legio.server.HttpApi.URL_ATTRIBUTE)));
        console.<String, String>memberMap("cities").put("IT", "Roma");
        LegioFiles.on(console, System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo"))
                .write("guide.txt", new java.io.ByteArrayInputStream("Salve".getBytes()));
        run(page, "fill", "2000");
        run(page, "total"); // deploys the console's tasks: an application
        String screenshots = System.getenv("LEGIO_TEST_SCREENSHOTS");
        try (HeadlessBrowser browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"))) {
            // Start from the launcher's local file, so the first navigation is cross-site.
            browser.navigate(page.opener().toUri().toString(), base(page) + "/");
            browser.await("document.getElementById('live-label').textContent", "En direct"::equals);
            // A fresh document can read the service history, independent of the previous tab.
            browser.navigate("about:blank");
            browser.navigate(base(page) + "/#events");
            browser.await(
                    "document.querySelector('.event-log')?.innerText.includes('Début de la collecte')", "true"::equals);
            // Follow hash links in the established session, never replay the one-use launch URL.
            browser.navigate(base(page) + "/#cluster");
            browser.await("document.getElementById('live-label').textContent", "En direct"::equals);
            browser.await("document.querySelectorAll('.roster tbody tr').length", "2"::equals); // data members
            browser.eval("location.hash = '#members'");
            browser.await("document.querySelectorAll('.roster tbody tr').length", "3"::equals);
            String rows = browser.eval("document.querySelector('.roster tbody').innerText");
            assertTrue(rows.contains("lite") && rows.contains("ce nœud"), rows);
            browser.eval("location.hash = '#apps'");
            browser.await("document.querySelector('main').innerText.includes('legio-console-')", "true"::equals);
            browser.eval("location.hash = '#cluster'");
            browser.await("document.querySelectorAll('#measure').length", "1"::equals);
            assertEquals("10", browser.eval("document.querySelectorAll('#measure optgroup option').length"));
            browser.eval("""
                    (() => {
                      const select = document.getElementById('measure');
                      select.value = 'write.rate';
                      select.dispatchEvent(new Event('change'));
                      document.getElementById('traffic-filter').click();
                    })()
                    """);
            browser.await(
                    "document.querySelector('.traffic-scope')?.innerText.includes('3/3 membres mesurés')",
                    "true"::equals);
            assertEquals("4", browser.eval("document.getElementById('traffic-member').options.length"));
            browser.eval("""
                    (() => {
                      const source = document.getElementById('traffic-source');
                      source.value = 'java';
                      source.dispatchEvent(new Event('change'));
                      const target = document.getElementById('traffic-member');
                      target.selectedIndex = 1;
                      target.dispatchEvent(new Event('change'));
                    })()
                    """);
            browser.await("document.querySelector('.scope')?.innerText.includes('30 s')", "true"::equals);
            assertEquals("java", browser.eval("document.getElementById('traffic-source').value"));
            assertEquals("1", browser.eval("document.getElementById('traffic-member').selectedIndex"));
            checkDrainAction(browser, true);
            browser.eval("document.getElementById('detail-resources').click()");
            browser.await(
                    "document.querySelector('.inspector .jvm')?.innerText.includes('Threads plateforme')",
                    "true"::equals);
            assertTrue(browser.eval("document.querySelector('.inspector .jvm').innerText")
                    .contains(started.getFirst().localMember().address().toString()));
            checkObservatory(browser);
            checkNetworkView(browser, true);
            screenshot(browser, screenshots, "cluster");

            browser.navigate(base(page) + "/#maintenance");
            browser.await("document.getElementById('rolling-plan')?.disabled", "false"::equals);
            // The page reads the state every second: a click during that read still prepares the plan,
            // and the late answer of the read does not replace it.
            browser.eval("""
                    (async () => {
                      const original = window.api;
                      window.api = (path, init) => path !== "/api/rolling" ? original(path, init) :
                        new Promise(resolve => {
                          window.answerRead = resolve;
                          window.api = original;
                        });
                      while (!window.answerRead) {
                        rolling.refresh();
                        await new Promise(resolve => setTimeout(resolve, 10));
                      }
                      document.getElementById("rolling-plan").click();
                    })()
                    """);
            browser.await(
                    "document.querySelector('.rolling [role=status]')?.innerText.includes('--supervise')",
                    "true"::equals);
            assertEquals("true", browser.eval("""
                    (async () => {
                      answerRead({ id: "", phase: "IDLE", active: false, completed: 0, detail: "", servers: [] });
                      await new Promise(resolve => setTimeout(resolve));
                      return document.querySelector(".rolling [role=status]")?.innerText.includes("--supervise");
                    })()
                    """));
            assertEquals("true", browser.eval("document.getElementById('rolling-start') === null"));

            // The partition grid.
            browser.navigate(base(page) + "/#partitions");
            browser.await("document.querySelectorAll('.pgrid .cell').length", "271"::equals);

            // A map: its entries, then a put through the form.
            browser.navigate(base(page) + "/#maps");
            browser.await("document.querySelector('.map-overview')?.innerText.includes('cities')", "true"::equals);
            assertEquals("false", browser.eval("document.querySelector('main').innerText.includes('Roma')"));
            browser.eval("document.querySelector('.map-overview a[href=\"#maps/cities\"]').click()");
            browser.await("document.querySelector('main').innerText.includes('Roma')", "true"::equals);
            browser.eval("document.getElementById('write-entry').click()");
            assertEquals("entry-key", browser.eval("document.activeElement.id"));
            browser.eval("(() => { document.getElementById('entry-key').value = 'ES';"
                    + " document.getElementById('entry-value').value = 'Madrid';"
                    + " document.querySelector('.side .form').requestSubmit(); })()");
            browser.await("document.querySelector('main').innerText.includes('Madrid')", "true"::equals);
            assertEquals("Madrid", console.<String, String>memberMap("cities").get("ES"));
            screenshot(browser, screenshots, "maps");

            // The terminal.
            browser.eval("document.getElementById('terminal-toggle').click()");
            browser.await("document.getElementById('term-input') !== null", "true"::equals);
            browser.eval("(() => { const input = document.getElementById('term-input'); input.value = 'get cities ES';"
                    + " input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' })); })()");
            browser.await("document.getElementById('screen').innerText", text -> text.contains("Madrid"));
            // It stays open, with its screen, while the views change.
            browser.eval("location.hash = '#members'");
            browser.await("!!document.querySelector('.member-table')", "true"::equals);
            assertTrue(
                    browser.eval("document.getElementById('screen').innerText").contains("Madrid"));
            screenshot(browser, screenshots, "terminal");
            browser.eval("document.getElementById('terminal-toggle').click()");
            assertEquals("true", browser.eval("document.getElementById('terminal').hidden"));

            // Files and compute.
            browser.navigate(base(page) + "/#files");
            browser.await("document.querySelector('main').innerText.includes('guide.txt')", "true"::equals);
            screenshot(browser, screenshots, "files");
            browser.navigate(base(page) + "/#compute");
            browser.await("!!document.getElementById('form-nodes')", "true"::equals);
            browser.eval("document.getElementById('form-nodes').click()");
            browser.eval("document.querySelector('.form').requestSubmit()");
            String nodes = browser.await(
                    "document.querySelector('.log') ? document.querySelector('.log').innerText : ''",
                    text -> text.contains("primary for"));
            assertTrue(!nodes.contains("(this node)") && nodes.contains("primary for"), nodes);
            screenshot(browser, screenshots, "compute");

            // One hot key, visible after completion on both web consoles.
            long count = io.fginc.legio.dataset.api.Datasets.on(started.getFirst())
                    .range(0, 1000, 4)
                    .toKeyed(n -> n < 900 ? 0L : n, n -> n)
                    .groupByKey()
                    .count();
            assertEquals(101, count);
            browser.navigate(base(page) + "/#datasets");
            browser.await("!!document.querySelector('.job-name a')", "true"::equals);
            browser.eval("document.querySelector('.job-name a').click()");
            browser.await("document.querySelectorAll('.stage-edge button').length >= 2", "true"::equals);
            browser.await(
                    "document.querySelector('.stage-table').innerText",
                    text -> text.contains("shuffle 0")
                            && text.contains("Partitions les plus lentes")
                            && text.matches("(?s).*P[0-9]+.*"));
            assertEquals(
                    "TR",
                    browser.eval(
                            "(document.querySelector('.stage-edge button').click(), document.activeElement.tagName)"));
            browser.eval("render()");
            assertTrue(browser.eval("document.querySelector('.side').innerText").contains("Étape #0"));
            assertEquals("#0", browser.eval("document.querySelector('.stage-table tr.selected td').innerText"));
            screenshot(browser, screenshots, "datasets");

            // The read-only console of legio-server renders the same cluster view with the shared common.js.
            try (io.fginc.legio.server.HttpApi server = io.fginc.legio.server.HttpApi.local(started.getFirst())) {
                browser.navigate("http://127.0.0.1:" + server.port() + "/#cluster");
                String members = browser.await(
                        "document.querySelector('main table tbody')?.querySelectorAll('tr').length ?? 0", "2"::equals);
                assertEquals("2", members);
                assertEquals("10", browser.eval("document.querySelectorAll('#measure optgroup option').length"));
                browser.eval("""
                        (() => {
                          const select = document.getElementById('measure');
                          select.value = 'write.p95Ms';
                          select.dispatchEvent(new Event('change'));
                          document.getElementById('traffic-filter').click();
                          const service = document.getElementById('traffic-source');
                          service.value = 'local';
                          service.dispatchEvent(new Event('change'));
                        })()
                        """);
                browser.await("document.querySelector('.scope')?.innerText.includes('PUT et DELETE')", "true"::equals);
                assertEquals("write.p95Ms", browser.eval("document.getElementById('measure').value"));
                checkDrainAction(browser, false);
                checkObservatory(browser);
                checkNetworkView(browser, false);
                browser.navigate("http://127.0.0.1:" + server.port() + "/#datasets");
                browser.await("!!document.querySelector('.job-name a')", "true"::equals);
                browser.eval("document.querySelector('.job-name a').click()");
                browser.await("document.querySelectorAll('.stage-edge button').length >= 2", "true"::equals);
                browser.navigate("http://127.0.0.1:" + server.port() + "/#maps");
                browser.await("document.querySelector('.map-overview')?.innerText.includes('cities')", "true"::equals);
                assertEquals("false", browser.eval("document.querySelector('main').innerText.includes('Roma')"));
                browser.eval("document.querySelector('.map-overview a[href=\"#maps/cities\"]').click()");
                browser.await("document.querySelector('main').innerText.includes('Madrid')", "true"::equals);
            }
        }
    }

    @Test
    void exitCommandsRequireRecentReadyAndRestartRequiresSupervision() {
        long now = 123456L;
        Map<String, String> ready = Map.of("legio.type", "Server", "legio.maintenance", "READY|0|0|" + now + "|0|");
        EmbeddedClient.requireReady(ready, "stop", now);
        assertThrows(IllegalArgumentException.class, () -> EmbeddedClient.requireReady(ready, "restart", now));
        var supervised = new java.util.HashMap<>(ready);
        supervised.put("legio.supervised", "true");
        EmbeddedClient.requireReady(supervised, "restart", now);
        for (String action : List.of("stop", "restart")) {
            assertThrows(
                    IllegalArgumentException.class, () -> EmbeddedClient.requireReady(supervised, action, now + 10000));
            assertThrows(
                    IllegalArgumentException.class, () -> EmbeddedClient.requireReady(supervised, action, now - 10000));
            for (String phase : List.of("ACTIVE", "PREPARING", "DRAINING", "BLOCKED", "OBSERVED_READY")) {
                var invalid = new java.util.HashMap<>(supervised);
                invalid.put("legio.maintenance", phase + "|0|0|" + now + "|0|");
                assertThrows(IllegalArgumentException.class, () -> EmbeddedClient.requireReady(invalid, action, now));
            }
        }
    }

    private static void checkDrainAction(HeadlessBrowser browser, boolean console) throws Exception {
        browser.eval(
                "document.getElementById('member-' + state.info.members.find(m => m.attributes?.['legio.type'] === 'Server').uuid).click()");
        browser.await("document.querySelector('.inspector')?.innerText.includes('Server')", "true"::equals);
        checkDoctor(browser, console);
        // Without a report, the read-only page has no maintenance to show.
        assertEquals(String.valueOf(console), browser.eval("!!document.getElementById('detail-maintenance')"));
        if (console) browser.eval("document.getElementById('detail-maintenance').click()");
        assertEquals(String.valueOf(console), browser.eval("!!document.querySelector('#maintenance-action')"));
        assertEquals(String.valueOf(console), browser.eval("!!document.querySelector('#maintenance-preview')"));
        if (console) {
            String estimate = browser.eval("""
                    (async () => {
                      const original = window.runJson;
                      const target = state.info.members.find(m => m.attributes?.["legio.type"] === "Server");
                      try {
                        window.runJson = async (command, [op, uuid, generation]) => {
                          if (command !== "maintenance" || op !== "preview" ||
                              uuid !== target.uuid || generation !== String(target.generation))
                            throw new Error("Wrong preview target");
                          return {uuid, generation: target.generation, feasible: false, checkedAt: Date.now(),
                            reason: "Insufficient block capacity", destinations: [{address: "server-b", uuid: "b",
                            copies: 4, primaries: 2, liveBytes: 500, nativeBytes: 0, blockBytes: 100}]};
                        };
                        document.getElementById("maintenance-preview").click();
                        await Promise.resolve();
                        return document.querySelector(".drain-estimate")?.innerText;
                      } finally { window.runJson = original; }
                    })()
                    """);
            assertTrue(
                    estimate.contains("Retrait refusé")
                            && estimate.contains("Insufficient block capacity")
                            && estimate.contains("server-b")
                            && estimate.contains("Nouvelles copies 4"),
                    estimate);
        }
        assertEquals("false", browser.eval("!!document.querySelector('#maintenance-stop, #maintenance-restart')"));
        // Exercise a snapshot without sending destructive commands to the shared test cluster.
        String controls = browser.eval("""
                (async () => {
                  const peer = state.info.members.find(m => m.attributes?.["legio.type"] === "Server");
                  const original = peer.attributes;
                  const prompts = [];
                  window.confirm = text => { prompts.push(text); return false; };
                  function show(phase, age = 0, supervised = true) {
                    peer.attributes = { ...original, "legio.supervised": String(supervised),
                      "legio.maintenance": phase + "|0|0|" + (Date.now() - age) + "|0|" };
                    render();
                    document.getElementById('detail-maintenance').click();
                    return [...document.querySelectorAll('#maintenance-stop, #maintenance-restart')];
                  }
                  try {
                    if (show("DRAINING").length || show("BLOCKED").length || show("READY", 11000).length)
                      return "unsafe";
                    const actions = show("READY");
                    if (document.getElementById("maintenance-preview") || document.querySelector(".drain-estimate"))
                      return "stale preview";
                    if (!actions.length) return "read-only";
                    for (const button of actions) {
                      button.click();
                      const prompt = prompts.at(-1);
                      if (!prompt?.includes(button.textContent) || !prompt.includes(peer.uuid + "@" + peer.generation))
                        return "missing confirmation";
                    }
                    window.confirm = () => {
                      peer.attributes["legio.maintenance"] = "BLOCKED|0|0|" + Date.now() + "|0|";
                      return true;
                    };
                    document.getElementById("maintenance-stop").click();
                    if (document.getElementById("maintenance-stop") ||
                        !document.querySelector(".maintenance [role=status]")?.textContent.includes("à revérifier"))
                      return "stale confirmation";
                    const sent = [], original_run = window.run;
                    window.run = async words => { sent.push(words.join(" ")); return { code: 1, errors: "Refused" }; };
                    try {
                      window.confirm = text => { prompts.push(text); return true; };
                      show("READY");
                      const heap = size => {
                        const field = document.getElementById("maintenance-heap");
                        field.value = size;
                        field.dispatchEvent(new Event("input", { bubbles: true }));
                        render();
                        if (document.getElementById("maintenance-heap").value !== size) return "lost";
                        document.getElementById("maintenance-restart").click();
                      };
                      const asked = prompts.length;
                      if (heap("8 gigas")) return "heap lost";
                      if (prompts.length !== asked || sent.length) return "invalid heap sent";
                      if (heap("8G")) return "heap lost";
                      if (!prompts.at(-1).includes("Mémoire Java : 8g") || !sent.at(-1)?.endsWith(" --heap=8g"))
                        return "heap not sent " + sent;
                      await new Promise(done => setTimeout(done));
                    } finally { window.run = original_run; }
                    show("READY", 0, false);
                    if (document.getElementById("maintenance-heap")) return "heap without supervision";
                    return actions.map(b => b.textContent).join(",") + "," +
                      document.getElementById("maintenance-restart").disabled + "," +
                      document.getElementById("maintenance-stop").disabled;
                  } finally {
                    delete window.confirm;
                    peer.attributes = original;
                    render();
                  }
                })()
                """);
        assertEquals(console ? "Redémarrer,Arrêter,true,false" : "read-only", controls);
        if (console) {
            browser.eval(
                    "(() => {window.confirm = msg => {window.drainPrompt=msg; return false;}; document.querySelector('#maintenance-action').click();})()");
            browser.await("window.drainPrompt?.includes('Mettre en maintenance')", "true"::equals);
            browser.eval(
                    "(() => {window.confirm = () => true; document.querySelector('#maintenance-action').click();})()");
            browser.await(
                    "document.querySelector('.maintenance [role=status]')?.innerText.includes('ne publie aucune adresse')",
                    "true"::equals);
            browser.eval("delete window.confirm");
        }
    }

    private static void checkDoctor(HeadlessBrowser browser, boolean console) throws Exception {
        browser.eval("document.getElementById('open-doctor').click()");
        assertEquals("true", browser.eval("document.querySelector('dialog.doctor').open"));
        browser.await(
                "document.querySelector('.doctor a[href$=\"doctor.html#overview\"]')?.rel.includes('noreferrer')",
                "true"::equals);
        if (!console) {
            assertEquals("false", browser.eval("!!document.querySelector('#run-doctor')"));
            assertEquals(
                    "true",
                    browser.eval(
                            "document.querySelector('.doctor code').innerText === 'legio --server ' + location.origin + ' doctor --json'"));
            closeDoctor(browser);
            return;
        }
        // The Server peer is selected, but local checks must still run on the lite observer.
        assertEquals(
                "true",
                browser.eval(
                        "document.querySelector('.doctor small').innerText.includes(memberLabel(state.info.members.find(m => m.local)))"));
        browser.eval("document.querySelector('#run-doctor').click()");
        browser.await("document.querySelectorAll('.doctor [data-check]').length", "5"::equals);
        browser.await("document.querySelector('.doctor [role=status] strong')?.innerText", "Sain"::equals);
        browser.eval("""
                (() => {
                  const original = run;
                  window.simulateDoctor = (status, code) => {
                    const checks = Object.fromEntries(['network','copies','memory','configuration','storage']
                      .map(key => [key, {status: key === 'storage' ? status : 'OK', message: key}]));
                    run = async words => {
                      if (words.join(' ') !== 'doctor --json') return original(words);
                      if (!status) throw new Error('confidential');
                      return { code, output: JSON.stringify({status: code === 5 ? 'DEGRADED' : 'INCOMPLETE', checks}) };
                    };
                    try { document.querySelector('#run-doctor').click(); } finally { run = original; }
                  };
                  simulateDoctor('DEGRADED', 5);
                })()
                """);
        browser.await("document.querySelector('.doctor [role=status] strong')?.innerText", "Dégradé"::equals);
        assertEquals(
                "true",
                browser.eval(
                        "document.querySelector('[data-check=storage] a').href.endsWith('/ui/doctor.html#storage')"));
        browser.eval("simulateDoctor('UNAVAILABLE', 3)");
        browser.await("document.querySelector('.doctor [role=status] strong')?.innerText", "Incomplet"::equals);
        assertEquals(
                "true",
                browser.eval(
                        "document.querySelector('[data-check=storage] a').href.endsWith('/ui/doctor.html#incomplete')"));
        assertEquals("4", browser.eval("document.querySelectorAll('.doctor .badge.ok').length"));
        browser.eval("simulateDoctor(null)");
        browser.await(
                "document.querySelector('.doctor [role=status]')?.innerText.includes('collecte indisponible')",
                "true"::equals);
        assertFalse(browser.eval("document.querySelector('.doctor').innerText").contains("confidential"));
        closeDoctor(browser);
    }

    private static void closeDoctor(HeadlessBrowser browser) throws Exception {
        browser.eval("document.getElementById('close-doctor').click()");
        browser.await("!document.querySelector('.doctor')", "true"::equals);
    }

    private static void checkAlerts(HeadlessBrowser browser) throws Exception {
        assertEquals("true", browser.eval("""
            (() => {
              let state;
              const step = (over, t) => state = alertStep(state, over, t, 4000);
              return !step(true,0).active && !step(false,1000).change &&
                !step(true,2000).active && !step(null,4500).active && !step(true,6000).active &&
                !step(true,14000).active && step(true,18000).change === "Alerte" &&
                !step(true,19000).change && step(null,20000).active && !step(true,21000).change &&
                step(false,22000).change === "Retour à la normale" && !step(false,23000).change;
            })()
            """));
        assertEquals("true", browser.eval("""
            (() => {
              const observer = operationalAlerts(), events = [];
              const info = {cluster:'test',localMember:'unit',complete:true,partitionsAtRisk:1,blocksAtRisk:0};
              observer.reset(info, 'test');
              for (let t = 0; t <= 12000; t += 2000)
                observer.update(info, {heapUsed:90,heapMax:100,p99Ms:200}, t, events, 86400000);
              observer.update(null,null,14000,events);
              if (events.length !== 4 || !observer.button().innerText.includes('4 sans mesure')) return false;
              observer.update({...info,partitionsAtRisk:0}, {heapUsed:4,heapMax:100,p99Ms:1},16000,events,90*86400000);
              return events.length === 8 && events[0].title === 'Retour à la normale';
            })()
            """));
        browser.eval("document.querySelector('#alerts').click()");
        browser.await("document.querySelector('#alert-settings')?.open", "true"::equals);
        assertEquals("false", browser.eval("""
                (()=>{const f=document.querySelector('#alert-settings form');
                f.elements.heap.value=101;return f.checkValidity()})()
                """));
        browser.eval("""
                (()=>{const f=document.querySelector('#alert-settings form');
                f.elements.heap.value=88;f.requestSubmit()})()
                """);
        browser.await(
                "document.querySelector('#alert-settings [role=status]').textContent.includes('enregistrés')",
                "true"::equals);
        browser.eval("document.querySelector('#alert-settings button[type=button]').click()");
        browser.await("!document.querySelector('#alert-settings')", "true"::equals);
    }

    private static void press(HeadlessBrowser browser, String key, int code, int modifiers) {
        for (String type : List.of("rawKeyDown", "keyUp")) {
            browser.call("Input.dispatchKeyEvent", """
                    {"type":"%s","key":"%s","windowsVirtualKeyCode":%d,"modifiers":%d}
                    """.formatted(type, key, code, modifiers));
        }
    }

    private static void checkThemes(HeadlessBrowser browser) throws Exception {
        String mode = "document.documentElement.dataset.theme";
        String original = browser.eval(mode);
        String other = original.equals("dark") ? "light" : "dark";
        String background = "getComputedStyle(document.body).backgroundColor";
        String initialColor = browser.eval(background);
        browser.eval("document.getElementById('theme').focus()");
        assertEquals("theme", browser.eval("document.activeElement.id"));
        press(browser, " ", 32, 0);
        browser.await(mode, other::equals);
        browser.await(background, color -> !initialColor.equals(color));
        assertEquals(other, browser.eval("localStorage.getItem('legio-theme')"));
        press(browser, " ", 32, 0);
        browser.await(mode, original::equals);
        browser.await(background, initialColor::equals);
    }

    private static void checkObservatory(HeadlessBrowser browser) throws Exception {
        checkAlerts(browser);
        browser.await("document.querySelector('.trend')?.clientWidth > 0", "true"::equals);
        browser.eval("document.querySelector('#close-detail').click()");
        assertEquals("true", browser.eval("document.querySelector('.inspector') === null"));
        browser.eval("document.querySelector('.roster button').click()");
        browser.await("document.querySelectorAll('.inspector').length", "1"::equals);
        browser.eval("document.querySelector('#range-60').click()");
        assertEquals("true", browser.eval("document.querySelector('#range-60').getAttribute('aria-pressed')"));
        checkThemes(browser);
        press(browser, "k", 75, 2); // Ctrl+K
        browser.await(
                "document.querySelector('#finder').open && document.activeElement.matches('#finder input')",
                "true"::equals);
        press(browser, "Escape", 27, 0);
        browser.await("document.querySelector('#finder').open", "false"::equals);
        press(browser, "k", 75, 2);
        browser.await("document.activeElement.matches('#finder input')", "true"::equals);
        browser.call("Input.insertText", "{\"text\":\"Partition #270\"}");
        press(browser, "Enter", 13, 0);
        browser.await("document.querySelector('.side')?.innerText.includes('Partition #270')", "true"::equals);
        browser.eval("location.hash = '#balance'");
        browser.await(
                "document.querySelector('.load-overview')?.innerText.includes('Activité des maps')", "true"::equals);
        assertEquals("true", browser.eval("document.querySelector('.side').innerText.includes('Volume des maps')"));
        checkPrimaryLoads(browser);
        browser.eval("document.querySelector('.side .dismiss').click()");
        assertEquals("true", browser.eval("document.querySelector('.side') === null"));
        browser.eval("location.hash = '#members'");
        browser.await("document.querySelector('.member-table')?.innerText.includes('Console')", "true"::equals);
        String types = browser.eval("""
                [...document.querySelectorAll('.member-table tbody tr')]
                  .map(r => r.querySelector('.who small').innerText).sort().join(',')
                """);
        assertEquals("Console · lite,Embedded · données,Server · données", types);
        assertEquals("2", browser.eval("document.querySelectorAll('.member-table .oi-database').length"));
        assertEquals("1", browser.eval("document.querySelectorAll('.member-table .oi-feather').length"));
        browser.eval("location.hash = '#network'");
        browser.await("document.querySelector('.network')?.innerText.includes('Console · lite')", "true"::equals);
        browser.eval("location.hash = '#events'");
        browser.await("document.querySelector('.event-log')?.innerText.includes('Début')", "true"::equals);
        // The filter is applied while typing and kept in the address; clearing it brings the lines back.
        browser.eval("document.getElementById('log-search').focus()");
        browser.call("Input.insertText", "{\"text\":\"introuvable\"}");
        browser.await("document.querySelectorAll('.log-line').length", "0"::equals);
        assertEquals("#events/q%3Dintrouvable", browser.eval("location.hash"));
        browser.eval("document.querySelector('.log-clear').click()");
        browser.await("document.querySelectorAll('.log-line').length > 0", "true"::equals);
        browser.eval("document.querySelector('.log-more').click()");
        assertEquals("1", browser.eval("document.querySelectorAll('.log-detail').length"));
        assertEquals("application/zip", browser.eval("""
            (async () => {
                const link = document.querySelector('#diagnostic');
                if (link.search || link.origin !== location.origin) return 'unsafe';
                const r = await fetch(link.href);
                return r.headers.get('Content-Type');
            })()
            """));
        browser.eval("location.hash = '#cluster'");
        browser.await("document.querySelectorAll('.roster tbody tr').length", "2"::equals);
    }

    private static void checkPrimaryLoads(HeadlessBrowser browser) throws Exception {
        String result = browser.eval("""
                (() => {
                  const members = ['A','B','C','Lite'].map((uuid, index) => ({
                    uuid, generation: 1, state: 'ALIVE', lite: index === 3, local: index === 0,
                    primaries: index < 2 ? 4 : index === 2 ? 1 : 0, storage: index === 2 ? null : {},
                    host: '127.0.0.1', port: 5701 + index
                  }));
                  const partitions = Array.from({length: 9}, (_, id) => ({
                    id, replicas: [members[Math.floor(id/4)].uuid], epoch: 1,
                    load: id === 8 ? null : {bytes: 100, operations: 10}
                  }));
                  const info = {members, partitions, cluster: 'test', localMember: 'A'};
                  const initial = primaryLoads(info, null, 0);
                  if (initial.members.size !== 3 || initial.byMember.rate.count ||
                      initial.byMember.bytes.count !== 2 || initial.byMember.primaries.count !== 3 ||
                      initial.members.get('C').bytes !== null || memberLoad(initial, 'Lite')) return 'coverage';
                  for (const p of partitions) if (p.load) p.load.operations += 20;
                  const even = primaryLoads(info, initial, 2000);
                  if (even.byPartition.rate.mean !== 10 || even.byMember.bytes.mean !== 400 ||
                      even.byMember.rate.mean !== 40 || loadOverview(even).querySelector('button')) return 'even';
                  partitions[1].load.bytes = 4000;
                  partitions[7].load.operations += 200;
                  const skew = primaryLoads(info, even, 4000);
                  if (skew.byMember.rate.peak.member.uuid !== 'B' ||
                      skew.byMember.bytes.peak.member.uuid !== 'A') return 'skew';
                  const ids = [];
                  const panel = loadOverview(skew, null, id => ids.push(id));
                  for (const button of panel.querySelectorAll('button')) button.click();
                  if (ids.join(',') !== '1,7' || panel.querySelectorAll('.warn').length !== 2) return 'links';
                  if (memberLoad(skew, 'A').querySelectorAll('.warn').length !== 1) return 'member';
                  if (primaryLoads(info, skew, 12000).byPartition.rate.count) return 'pause';
                  partitions[0].epoch++;
                  partitions[1].load.operations = 0;
                  partitions[2].load = null;
                  partitions[3].replicas = ['B'];
                  members[1].generation++;
                  const reset = primaryLoads(info, skew, 6000);
                  if (reset.byPartition.rate.count || reset.members.get('A').bytes !== null) return 'reset';
                  return 'ok';
                })()
                """);
        assertEquals("ok", result);
    }

    @Test
    void followKeyAndShowTcpRatesFromLiteConsole(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent());
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("flow"))) {
            browser.navigate(web().url() + "#flux");
            browser.await("document.querySelector('#flow-follow')?.disabled", "false"::equals);
            browser.eval("""
                    (() => {
                      document.querySelector('#flow-map').value = 'flow-test';
                      document.querySelector('#flow-key').value = 'private-key';
                      document.querySelector('#flow-follow').click();
                    })()
                    """);
            browser.await("document.querySelectorAll('.flow-copy').length", "2"::equals);
            var map = console.map("flow-test");
            map.put("private-key", "private-value");
            map.get("private-key");
            browser.await("document.querySelector('.flow-events')?.innerText.includes('Réplication')", "true"::equals);
            browser.await("document.querySelector('.flow-events')?.innerText.includes('Lectures')", "true"::equals);
            browser.await("document.querySelector('.flow-graph')?.innerText.includes('/s')", "true"::equals);
            assertEquals(
                    "false",
                    browser.eval(
                            "document.body.innerText.includes('private-value') || location.href.includes('private-key')"));
            browser.eval("document.querySelector('#flow-stop').click()");
            assertEquals("0", browser.eval("document.querySelectorAll('.flow-copy').length"));
            browser.eval("location.hash = '#members'");
            browser.await("flowSession === null", "true"::equals);
        }
    }

    @Test
    void observeBetweenTwoDataMembersFromTheLiteConsole(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent());
        var first = started.getFirst();
        var second = started.get(1);
        first.probe(second.localMember()).join();
        second.probe(first.localMember()).join();
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("links"))) {
            browser.navigate(web().url() + "#network");
            browser.await("document.querySelector('#net-from')?.options.length", "3"::equals);
            browser.eval("""
                    (() => {
                      const select = document.querySelector('#net-from');
                      select.value = state.info.members.find(m => !m.lite && m.uuid !== document.querySelector('#net-to').value).uuid;
                      select.dispatchEvent(new Event('change'));
                      document.querySelector('#net-inspect').click();
                    })()
                    """);
            browser.await("document.querySelectorAll('.net-inspector tbody tr td:nth-child(6)').length", "2"::equals);
            browser.await("document.querySelector('.net-inspector table')?.innerText.includes('/s')", "true"::equals);
            browser.await("document.querySelectorAll('.net-flow').length", "2"::equals);
            browser.eval("document.querySelector('#net-inspect').click()");
            browser.await(
                    "document.querySelector('.net-inspector p')?.innerText.includes('Dernier relevé')", "true"::equals);
            browser.await("document.querySelectorAll('.net-graph path.unknown').length", "2"::equals);
        }
    }

    private static void checkNetworkView(HeadlessBrowser browser, boolean lite) throws Exception {
        browser.eval("location.hash = '#network'");
        browser.await("document.querySelectorAll('.net-graph path.unknown').length", "2"::equals);
        assertEquals(lite ? "0" : "1", browser.eval("document.querySelectorAll('.net-copies').length"));
        assertEquals(
                lite ? "Lite" : "Data", browser.eval("document.querySelector('.net-local .member-role').ariaLabel"));
        assertEquals("Data,Data,Lite", browser.eval("""
                [...document.querySelectorAll('.net-heading .member-role')]
                  .filter(i => i.offsetWidth && getComputedStyle(i).maskImage !== 'none')
                  .map(i => i.ariaLabel).sort().join(',')
                """));
        screenshot(browser, System.getenv("LEGIO_TEST_SCREENSHOTS"), lite ? "lite" : "data");
        browser.eval("document.getElementById('net-check').click()");
        browser.await("document.querySelectorAll('.net-result.reachable').length", "2"::equals);
        browser.eval("render()");
        browser.await("document.querySelectorAll('.net-graph path.reachable').length", "2"::equals);
        assertTrue(
                browser.eval("document.querySelector('.net-result').innerText").contains(" ms"));
        // A restart may keep its UUID. A result for the old process must disappear.
        assertEquals("1", browser.eval("""
                (() => {
                  const peer = state.info.members.find(m => !m.local && !m.attributes["legio.type"]);
                  peer.generation++;
                  peer.attributes['http.url'] = 'http://localhost:9000/';
                  render();
                  return document.querySelectorAll('.net-peer[data-link="unknown"] a[href="http://localhost:9000/#network"]').length;
                })()
                """));
    }

    @Test
    void exploresOneJsonPageAndFollowsChangesWithoutOverwritingEdits(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        var node = started.getFirst();
        var rows = node.<String, String>memberMap("json-page");
        rows.put("a", "{\"customer\":{\"score\":10},\"title\":\"<img src=x>\"}");
        rows.put("c", "plain-text");
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("json"));
                var server = io.fginc.legio.server.HttpApi.local(node)) {
            browser.navigate(web().url());
            for (String root : List.of(base(web()), "http://127.0.0.1:" + server.port())) {
                rows.put("b", "{\"customer\":{\"score\":2}}");
                browser.navigate(root + "/#maps/json-page");
                browser.await(
                        "document.querySelector('.map-entries tbody')?.innerText.includes('plain-text')",
                        "true"::equals);
                browser.eval("""
                        (() => {
                          document.querySelector('#json-toggle').click();
                          const path = document.querySelector('#json-path');
                          path.value = 'customer.score';
                          path.dispatchEvent(new Event('input'));
                          const sort = document.querySelector('#json-order');
                          sort.value = 'asc';
                          sort.dispatchEvent(new Event('change'));
                        })()
                        """);
                assertEquals(
                        "2,10,—",
                        browser.eval(
                                "[...document.querySelectorAll('.json-value')].map(c => c.textContent).join(',')"));
                browser.eval("document.querySelectorAll('.map-entries tbody tr')[1].click()");
                assertTrue(browser.eval("document.querySelector('.json-detail').innerText")
                        .contains("<img src=x>"));
                assertEquals("false", browser.eval("!!document.querySelector('.map-entries img, .side img')"));
                browser.eval("""
                        (() => {
                          const filter = document.querySelector('#json-filter');
                          filter.value = '2';
                          filter.dispatchEvent(new Event('input'));
                          document.querySelector('#follow-page').click();
                          const editor = document.querySelector('#entry-value');
                          if (editor) {
                            editor.focus();
                            editor.value = 'draft';
                            editor.dispatchEvent(new Event('input'));
                          }
                        })()
                        """);
                assertEquals("1", browser.eval("document.querySelectorAll('.map-entries tbody tr').length"));
                rows.put("b", "{\"customer\":{\"score\":22}}");
                browser.await("document.querySelector('.json-value')?.textContent", "22"::equals);
                assertEquals("2", browser.eval("document.querySelector('#json-filter').value"));
                if (root.equals(base(web()))) {
                    assertEquals("draft", browser.eval("document.querySelector('#entry-value').value"));
                    assertEquals("entry-value", browser.eval("document.activeElement.id"));
                }
                browser.eval("""
                        (() => {
                          const original = window.fetch;
                          window.fetch = (url, init) => {
                            if (url.includes('/entries?') || (url === '/api/run' && init.body.get('w') === 'list')) {
                              if (!window.deniedOnce) {
                                window.deniedOnce = true;
                                return Promise.resolve(new Response('{"error":"Access denied"}', {status:403}));
                              }
                              window.pageRequest = init.signal;
                              return new Promise(() => {});
                            }
                            return original(url, init);
                          };
                        })()
                        """);
                browser.await(
                        "document.querySelector('.map-entries .error')?.innerText",
                        "Accès refusé. Vérifiez vos droits."::equals);
                assertEquals("false", browser.eval("document.querySelector('#follow-page').checked"));
                assertEquals(
                        "false",
                        browser.eval(
                                "!!document.querySelector('.map-entries tbody, .side .json-detail, #json-fields option')"));
                browser.eval(
                        "[...document.querySelectorAll('.map-panel button')].find(b => b.innerText === 'Actualiser').click()");
                browser.await("!!window.pageRequest", "true"::equals);
                browser.navigate(root + "/#cluster");
                browser.await("window.pageRequest?.aborted", "true"::equals);
            }
        }
    }

    @Test
    void anInstalledViewWhoseServiceIsDownKeepsItsTabAndSaysWhy(@TempDir Path dir) throws Exception {
        Optional<Path> executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(
                executable.isPresent(),
                "no Chrome, Chromium or Edge found; set " + HeadlessBrowser.BROWSER_VARIABLE + " to run this test");
        String screenshots = System.getenv("LEGIO_TEST_SCREENSHOTS");
        try (HeadlessBrowser browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"))) {
            browser.navigate(web().url());
            browser.await("document.getElementById('live-label').textContent", "En direct"::equals);
            browser.eval(INSTALLED_VIEW);
            String tab = "document.getElementById('tab-view-orders')?.textContent";
            String text = "document.querySelector('#view').innerText.replace(/\\s+/g, ' ')";
            // Each read asks the services again, as the page does every 30 seconds.
            String shown = "(installedViews.discover(api), " + text + ")";
            browser.await(
                    "(installedViews.discover(api), location.hash = '#view-orders', " + tab + ")", "Commandes"::equals);
            browser.eval(
                    "(() => { const q = document.getElementById('orders-filter'); q.focus(); q.value = 'lyon'; })()");

            answer(browser, "status", 503, "Service des commandes arrêté");
            String notice = browser.await(shown, t -> t.contains("indisponible"));
            assertTrue(
                    notice.startsWith(
                            "Commandes indisponible. Son service ne répond pas (Service des commandes arrêté)."
                                    + " Nouvel essai toutes les 30 s. Réessayer"),
                    notice);
            assertTrue(notice.contains("3 commandes"), notice);
            assertEquals("Commandes", browser.eval(tab));
            assertEquals(
                    "lyon",
                    browser.eval("document.activeElement.id === 'orders-filter' && document.activeElement.value"));
            screenshot(browser, screenshots, "console-ui-view-unavailable");

            answer(browser, "status", 403, "Droit de lecture requis");
            notice = browser.await(shown, t -> t.contains("Accès refusé"));
            assertTrue(notice.contains("(Droit de lecture requis). Vérifiez vos droits."), notice);
            assertFalse(notice.contains("3 commandes"), notice);
            assertEquals("Commandes", browser.eval(tab));
            screenshot(browser, screenshots, "console-ui-view-refused");

            browser.eval("answers.status = [200, { ready: true }]");
            browser.await(
                    "(document.getElementById('retry-view')?.click(), " + text + ")",
                    t -> t.contains("3 commandes") && !t.contains("indisponible"));

            answer(browser, "views", 503, "Hôte occupé");
            browser.await(shown, t -> t.contains("indisponible") && t.contains("3 commandes"));
            assertEquals("Commandes", browser.eval(tab));

            answer(browser, "views", 404, "Aucune vue");
            browser.await("(installedViews.discover(api), location.hash)", "#events"::equals);
            assertEquals("0", browser.eval("document.querySelectorAll('#tab-view-orders').length"));
        }
    }

    /** A view installed in the page alone: its module, and the answers of its routes in the variable answers. */
    private static final String INSTALLED_VIEW = """
            (() => {
              window.answers = { views: [200, { version: 1, views: ["orders"] }], status: [200, { ready: true }] };
              const real = window.fetch;
              window.fetch = (url, init) => {
                const route = String(url).match(/^\\/api\\/observatory\\/(?:views\\/orders\\/)?(views|status)$/)?.[1];
                if (!route) return real(url, init);
                return Promise.resolve(new Response(JSON.stringify(answers[route][1]), { status: answers[route][0] }));
              };
              const module = `export function create({ h, page, request }) {
                let shown;
                return { section: "events", title: "Commandes",
                  view: () => shown ??= page(null, h("input", { id: "orders-filter", "aria-label": "Filtrer" }), h("p", {}, "3 commandes")),
                  async available() { return (await request("status")).ready; } };
              }`;
              const map = document.createElement("script");
              map.type = "importmap";
              map.textContent = JSON.stringify({ imports: {
                "/api/observatory/views/orders/view.js": "data:text/javascript," + encodeURIComponent(module) } });
              document.head.append(map);
            })()""";

    /** The next answers of a route of the view, an error. */
    private static void answer(HeadlessBrowser browser, String route, int status, String error) {
        browser.eval("answers." + route + " = [" + status + ", { error: '" + error + "' }]");
    }

    @Test
    void everyFormOfThePageKeepsWhatIsTyped(@TempDir Path dir) throws Exception {
        Optional<Path> executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(
                executable.isPresent(),
                "no Chrome, Chromium or Edge found; set " + HeadlessBrowser.BROWSER_VARIABLE + " to run this test");
        WebConsole page = web();
        var map = console.<String, String>memberMap("--web");
        LegioFiles.on(console, System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo"))
                .write("-f", new java.io.ByteArrayInputStream("tiret".getBytes()));
        try (HeadlessBrowser browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"))) {
            browser.navigate(page.url() + "#maps/" + URLEncoder.encode("--web", StandardCharsets.UTF_8));
            browser.await("!!document.getElementById('write-entry')", "true"::equals);
            browser.eval("document.getElementById('write-entry').click()");
            browser.eval("window.confirm = () => true");
            ends(
                    "(fait)",
                    submit(
                            browser,
                            null,
                            "Écrire",
                            "put --ttl=120 -- --web --help -42",
                            "Clé",
                            "--help",
                            "Valeur",
                            "-42",
                            "Durée de vie (s)",
                            "120"));
            assertEquals("-42", map.get("--help"));
            ends("-42", submit(browser, null, "Lire", "get -- --web --help"));
            submit(
                    browser,
                    null,
                    "Écrire",
                    "putIfAbsent -- --web -x --help",
                    "Écrire",
                    "putIfAbsent",
                    "Clé",
                    "-x",
                    "Valeur",
                    "--help");
            submit(browser, null, "Écrire", "replace -- --web -x -y", "Écrire", "replace", "Valeur", "-y");
            assertEquals("-y", map.get("-x"));
            ends("true", submit(browser, null, "Vérifier", "contains -- --web -x"));
            act(browser, "type(null, 'Filtrer les clés…', '-x'); click(null, 'Filtrer')");
            browser.await(
                    "[...document.querySelectorAll('main tbody tr')].map(r => r.cells[0].innerText).join(',')",
                    "-x"::equals);
            submit(browser, null, "Supprimer", "del -- --web -x");
            assertNull(map.get("-x"));
            submit(browser, null, "Vider", "clear -- --web");
            assertEquals(0, map.size());

            browser.navigate(base(page) + "/#structures");
            browser.await("document.querySelectorAll('.menu button').length", "5"::equals);
            browser.eval("window.confirm = () => true");
            ends(
                    "-42",
                    submit(browser, "Compteur", "Ajouter", "counter add -- -k -42", "Nom", "-k", "Incrément", "-42"));
            ends("-42", submit(browser, "Compteur", "Lire", "counter get -- -k"));
            submit(browser, "Ensemble", "Ajouter", "set add -- --set -x", "Nom", "--set", "Élément", "-x");
            shows("-x", submit(browser, "Ensemble", "Lister", "set list -- --set"));
            submit(
                    browser,
                    "File",
                    "Déposer",
                    "queue offer --capacity=4 -- -file --help",
                    "Nom",
                    "-file",
                    "Élément",
                    "--help",
                    "Capacité",
                    "4");
            ends("--help", submit(browser, "File", "Consulter", "queue peek --capacity=4 -- -file"));
            ends("1", submit(browser, "File", "Compter", "queue size --capacity=4 -- -file"));
            ends(
                    "--help",
                    submit(
                            browser,
                            "File",
                            "Retirer",
                            "queue poll --capacity=4 --wait=1 -- -file",
                            "Attente au plus (s)",
                            "1"));
            String published = submit(
                    browser,
                    "Topic",
                    "Publier",
                    "topic publish --capacity=4 -- -topic --help",
                    "Nom",
                    "-topic",
                    "Message",
                    "--help");
            assertFalse(published.contains("usage") || published.contains("option"), published);
            submit(browser, "Identifiant", "Générer", "id");

            console.<String, String>memberMap("-w").put("--help", "-42");
            browser.navigate(base(page) + "/#compute");
            browser.await("document.querySelectorAll('.menu button').length", "4"::equals);
            browser.eval("window.confirm = () => true");
            shows(
                    "value = -42",
                    submit(
                            browser,
                            "Lire sur le primaire",
                            "Localiser",
                            "where -- -w --help",
                            "Map",
                            "-w",
                            "Clé",
                            "--help"));
            shows(
                    "primary for",
                    submit(browser, "Une tâche par membre", "Lancer", "nodes -- -w", "Map (facultative)", "-w"));
            ends(
                    "<n> must be at least 1",
                    submit(
                            browser,
                            "Total et meilleurs clients",
                            "Meilleurs clients",
                            "top -- -42",
                            "Nombre de clients",
                            "-42"));
            ends(
                    "<count> must be at least 1",
                    submit(browser, "Données de démo", "Remplir", "fill --seed=2026 -- -42", "Nombre", "-42"));

            browser.navigate(base(page) + "/#files");
            browser.await("document.querySelector('main').innerText.includes('-f')", "true"::equals);
            browser.eval("window.confirm = () => true");
            browser.eval("window.prompt = () => '-r'");
            act(browser, "click(null, 'Nouveau dossier')");
            ends("created legio:/demo/-r", result(browser, "mkdir -- -r"));
            browser.eval("window.prompt = () => '--help'");
            act(browser, "clickRow('-f', 'Afficher')");
            ends("tiret", result(browser, "cat -- -f"));
            act(browser, "clickRow('-f', 'Renommer')");
            succeeded(result(browser, "mv -- -f --help"));
            browser.await(names(), n -> n.contains(",--help,") && !n.contains(",-f,"));
            act(browser, "clickRow('--help', 'Supprimer')");
            succeeded(result(browser, "rm -- --help"));
            browser.await(names(), n -> !n.contains(",--help,"));
            act(browser, "clickRow('-r/', 'Supprimer')");
            succeeded(result(browser, "rm -- -r"));
            browser.await(names(), n -> !n.contains(",-r/,"));
        }
    }

    @Test
    void destructiveActionsAskRunOnceAndTellHowTheyEnded(@TempDir Path dir) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        WebConsole page = web();
        var map = console.<String, String>memberMap("articles");
        map.put("k1", "v");
        run(page, "total"); // deploys the console's tasks: an application
        String shots = System.getenv("LEGIO_TEST_SCREENSHOTS");
        try (var browser = HeadlessBrowser.start(executable.get(), dir.resolve("profile"))) {
            browser.navigate(page.url() + "#maps/articles");
            browser.await("!!document.getElementById('write-entry')", "true"::equals);
            // finish() lets the command on its way go, finish(message) makes it fail.
            browser.eval("""
                    (() => {
                      Object.assign(window, { asked: [], sent: [], agree: false });
                      window.confirm = question => { asked.push(question); return agree; };
                      const fetched = window.fetch;
                      window.fetch = async (url, init) => {
                        if (init?.method === 'PUT' && url.includes('b.txt')) return new Response('{"error":"disque plein"}', { status: 500 });
                        const words = init?.body instanceof URLSearchParams ? init.body.getAll('w') : [];
                        if (!['del', 'undeploy'].includes(words[0])) return fetched(url, init);
                        sent.push(words.join(' '));
                        const error = await new Promise(resolve => { window.finish = resolve; });
                        return error ? new Response(JSON.stringify({ error }), { status: 500 }) : fetched(url, init);
                      };
                      document.getElementById('write-entry').click();
                      document.getElementById('entry-key').value = 'k1';
                    })()
                    """);
            String delete = "[...document.querySelectorAll('.side button')].find(b => b.textContent === 'Supprimer')";
            browser.eval(delete + ".click()");
            assertEquals(
                    "Supprimer la clé « k1 » de la map articles ? 0", browser.eval("asked.join() + ' ' + sent.length"));
            browser.eval("(() => { agree = true; const b = " + delete + "; b.click(); b.click(); })()");
            browser.await("sent.length", "1"::equals);
            assertEquals("2 true", browser.eval("asked.length + ' ' + " + delete + ".disabled"));
            assertEquals("v", map.get("k1"));
            browser.eval("finish()");
            result(browser, "del -- articles k1");
            assertNull(map.get("k1"));
            assertEquals("false", browser.eval(delete + ".disabled"));

            browser.eval("(() => { asked.length = sent.length = 0; location.hash = '#apps'; })()");
            String remove =
                    "[...document.querySelectorAll('main tbody button')].find(b => b.textContent === 'Retirer')";
            browser.await("!!" + remove, "true"::equals);
            int count = Integer.parseInt(browser.eval("document.querySelectorAll('main tbody tr').length"));
            browser.eval("(() => { const b = " + remove + "; b.click(); b.click(); })()");
            browser.await("sent.length", "1"::equals);
            assertEquals("1 true", browser.eval("(render(), asked.length + ' ' + " + remove + ".disabled)"));
            browser.eval("finish('membre injoignable')");
            shows("membre injoignable", result(browser, browser.eval("sent[0]")));
            assertEquals("false", browser.eval(remove + ".disabled"));
            screenshot(browser, shots, "undeploy-failed");
            browser.eval(remove + ".click()");
            browser.await("sent.length", "2"::equals);
            browser.eval("finish()");
            browser.await("document.querySelectorAll('main tbody tr').length", String.valueOf(count - 1)::equals);
            assertFalse(result(browser, browser.eval("sent[1]")).contains("injoignable"));
            screenshot(browser, shots, "undeploy-done");

            browser.eval("(() => { asked.length = 0; agree = false; location.hash = '#structures'; })()");
            browser.await("!!document.getElementById('form-set')", "true"::equals);
            act(
                    browser,
                    "type('Ensemble', 'Nom', 'tags'); type('Ensemble', 'Élément', 'bleu'); click('Ensemble', 'Retirer');"
                            + " click('File', 'Retirer'); location.hash = '#compute'");
            browser.await("!!document.getElementById('form-fill')", "true"::equals);
            act(browser, "click('Données de démo', 'Remplir')");
            assertEquals(
                    "Retirer « bleu » de l’ensemble tags ?|Retirer le premier élément de la file jobs ? Les autres membres"
                            + " ne le recevront plus.|Remplacer tout le contenu de la map orders ?",
                    browser.eval("asked.join('|')"));

            browser.eval("(() => { asked.length = 0; location.hash = '#files'; })()");
            browser.await(
                    "!!document.querySelector('main tbody, main .empty')?.innerText && !!state.files.listing",
                    "true"::equals);
            String upload = """
                    (() => {
                      const input = document.querySelector('input[type=file]'), chosen = new DataTransfer();
                      for (const name of [%s]) chosen.items.add(new File(['Salve'], name));
                      input.files = chosen.files;
                      input.dispatchEvent(new Event('change'));
                    })()
                    """;
            browser.eval(upload.formatted("'a.txt', 'b.txt', 'c.txt'"));
            String sent = result(browser, "upload (3 fichiers)");
            assertTrue(sent.contains("2 envoyés, 1 en échec") && sent.contains("b.txt : disque plein"), sent);
            browser.await(names(), n -> n.contains(",a.txt,") && n.contains(",c.txt,"));
            screenshot(browser, shots, "upload-failed");
            assertEquals("0", browser.eval("asked.length"));
            browser.eval(upload.formatted("'a.txt', 'd.txt'"));
            assertEquals("Remplacer a.txt ? false", browser.eval("asked.join() + ' ' + !!state.files.sending"));
        }
    }

    // --- Helpers ---------------------------------------------------------------------------

    /**
     * Page helpers: panel(title) opens the form of that menu entry (the whole page for null), type()
     * fills one of its fields by label or placeholder, click() presses one of its buttons, clickRow()
     * a button in the detail of the table row whose name ends with the given text.
     */
    private static final String FORMS = """
            const panel = title => {
                if (title === null) return document.querySelector('#body');
                [...document.querySelectorAll('.menu button')].find(b => b.textContent === title).click();
                return document.querySelector('.form');
            };
            const type = (title, name, value) => {
                const input = [...panel(title).querySelectorAll('input, select')].find(i => i.placeholder === name
                    || i.parentElement.matches('label') && i.parentElement.firstChild.textContent === name);
                input.value = value;
                input.dispatchEvent(new Event('input'));
                input.dispatchEvent(new Event('change'));
            };
            const click = (title, text) => [...panel(title).querySelectorAll('button')].find(b => b.textContent === text).click();
            const clickRow = (name, text) => {
                const row = [...document.querySelectorAll('main tbody tr')].find(r => r.cells[0].innerText.trim().endsWith(name));
                if (!row.matches('.selected')) row.querySelector('td:last-child button').click();
                [...document.querySelectorAll('.side button')].find(b => b.textContent === text).click();
            };
            """;

    /** Fills a form's fields (label, value pairs), presses button, returns the result of command. */
    private static String submit(HeadlessBrowser browser, String form, String button, String command, String... fields)
            throws InterruptedException {
        String title = form == null ? "null" : HeadlessBrowser.quote(form);
        StringBuilder script = new StringBuilder(FORMS);
        for (int i = 0; i < fields.length; i += 2) {
            script.append("type(")
                    .append(title)
                    .append(", ")
                    .append(HeadlessBrowser.quote(fields[i]))
                    .append(", ")
                    .append(HeadlessBrowser.quote(fields[i + 1]))
                    .append(");\n");
        }
        script.append("click(")
                .append(title)
                .append(", ")
                .append(HeadlessBrowser.quote(button))
                .append(")");
        act(browser, script.toString());
        return result(browser, command);
    }

    private static void ends(String expected, String text) {
        assertTrue(text.endsWith(expected), text);
    }

    /** A result block without an error: the command line, then its output or (fait). */
    private static void succeeded(String text) {
        assertFalse(text.contains("usage") || text.contains("option") || text.contains("(code "), text);
    }

    /** The names of the files view's rows, each between commas: ",a,b/,". */
    private static String names() {
        return "',' + [...document.querySelectorAll('main tbody tr')].map(r => r.cells[0].innerText.trim() + ',').join('')";
    }

    private static void shows(String expected, String text) {
        assertTrue(text.contains(expected), text);
    }

    /** Runs statements in the page, after the helpers of {@link #FORMS}. */
    private static void act(HeadlessBrowser browser, String statements) {
        browser.eval("(() => {\n" + (statements.startsWith(FORMS) ? "" : FORMS) + statements + "\n})()");
    }

    /** The newest result block once it shows {@code command}: its text, the command line first. */
    private static String result(HeadlessBrowser browser, String command) throws InterruptedException {
        return browser.await(
                        "document.querySelector('.log .entry')?.innerText ?? ''",
                        text -> text.startsWith("legio> " + command + "\n"))
                .strip();
    }

    /** With LEGIO_TEST_SCREENSHOTS=<dir>, the page as shown, in <dir>/legio-console-ui-<name>.png. */
    private static void screenshot(HeadlessBrowser browser, String dir, String name) throws IOException {
        if (dir != null) Files.write(Path.of(dir, "legio-console-ui-" + name + ".png"), browser.screenshot());
    }

    private static String base(WebConsole page) {
        return page.url().substring(0, page.url().indexOf("/?token="));
    }

    private static HttpResponse<String> get(String url) throws IOException, InterruptedException {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> withCookie(String url, String cookie) throws IOException, InterruptedException {
        return HTTP.send(
                HttpRequest.newBuilder(URI.create(url)).header("Cookie", cookie).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> api(WebConsole page, String path) throws IOException, InterruptedException {
        return HTTP.send(
                HttpRequest.newBuilder(URI.create(base(page) + path))
                        .header(WebConsole.TOKEN_HEADER, page.token())
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> post(WebConsole page, String path, String form)
            throws IOException, InterruptedException {
        return HTTP.send(
                HttpRequest.newBuilder(URI.create(base(page) + path))
                        .header(WebConsole.TOKEN_HEADER, page.token())
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(HttpRequest.BodyPublishers.ofString(form))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /** POST /api/run with the words of a command. */
    private static String run(WebConsole page, String... words) throws IOException, InterruptedException {
        HttpResponse<String> res = post(
                page,
                "/api/run",
                List.of(words).stream().map(w -> "w=" + encode(w)).collect(Collectors.joining("&")));
        assertEquals(200, res.statusCode(), res.body());
        return res.body();
    }

    private static String terminal(WebConsole page, String line) throws IOException, InterruptedException {
        HttpResponse<String> res = post(page, "/api/run", "line=" + encode(line));
        assertEquals(200, res.statusCode(), res.body());
        return res.body();
    }

    /** code, output and errors of a /api/run answer. */
    private static Map<String, String> result(String json) {
        return Map.of("code", field(json, "code"), "output", field(json, "output"), "errors", field(json, "errors"));
    }

    /** A field of a flat JSON object: a string decoded, or a number or boolean as written. */
    private static String field(String json, String name) {
        int start = json.indexOf("\"" + name + "\":");
        assertTrue(start >= 0, name + " in " + json);
        int value = start + name.length() + 3;
        if (json.charAt(value) == '"') return HeadlessBrowser.unquote(json, value);
        int end = value;
        while (end < json.length() && ",}".indexOf(json.charAt(end)) < 0) end++;
        return json.substring(value, end);
    }

    private static String encode(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static LegioNode start(String cluster, boolean lite, int port, int... seeds) {
        LegioConfig.Builder b = LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .computeWorker(!lite)
                .liteMember(lite);
        for (int s : seeds) {
            b.seeds("127.0.0.1:" + s);
        }
        LegioNode legio = LegioNode.start(b.build());
        started.add(legio);
        return legio;
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) fail("timed out waiting for the cluster");
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
    }
}
