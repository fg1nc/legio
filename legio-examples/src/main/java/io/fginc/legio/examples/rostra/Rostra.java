package io.fginc.legio.examples.rostra;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.rostra.Forum.User;
import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

/// Loopback chat UI backed by a local demo cluster or a single LAN member.
public final class Rostra implements AutoCloseable {
    private static final Gson JSON = new Gson();
    private static final String[] NAMES = {"Camille", "Alba", "Matteo", "Inès", "Sacha", "Lou", "Andrea", "Mila"};
    private static final int FILE_LIMIT = 2 * 1024 * 1024;
    private static final long SESSION_TTL = Duration.ofHours(12).toMillis();
    private final Map<String, Guest> sessions = new ConcurrentHashMap<>();
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore slots = new Semaphore(16);
    private final AtomicInteger next = new AtomicInteger();
    private final HttpServer server;
    private final String host;
    private final Agora cluster;
    private final Hosts hosts;
    private final Attachments files = new Attachments();

    private static final class Guest {
        volatile User user;
        String node;
        volatile long seen = System.currentTimeMillis();

        Guest(User user, String node) {
            this.user = user;
            this.node = node;
        }
    }

    private record Request(
            String room,
            String name,
            String avatar,
            String text,
            String id,
            String emoji,
            List<String> options,
            Integer option,
            String node,
            Boolean online,
            String filename,
            String data) {}

    /// Runs the interactive example through the shared launcher.
    /// @param args optional --lan and --no-browser flags
    /// @throws Exception if the demo fails to start
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            Demos.main("rostra");
            return;
        }
        String[] launch = new String[args.length + 1];
        launch[0] = "rostra";
        System.arraycopy(args, 0, launch, 1, args.length);
        Demos.main(launch);
    }

    /// Starts an interactive session and opens the local UI when requested.
    /// @param out demo log with the loopback link
    /// @param args options following the demo name
    /// @throws IOException if the local listener cannot start
    public static void serve(DemoOutput out, List<String> args) throws IOException {
        var options = RostraOptions.parse(args);
        var network = options.lan() ? RostraOptions.lanConfig(System.getenv()) : null;
        out.step(options.lan() ? "Un nœud Legio sur le réseau local" : "Trois nœuds Legio sur la boucle locale");
        Rostra app = new Rostra(0, !Boolean.parseBoolean(System.getenv("LEGIO_ROSTRA_EMPTY")), network);
        Runtime.getRuntime().addShutdownHook(new Thread(app::close));
        String link = app.url() + "/";
        out.println("Rostra • " + link);
        if (options.lan()) {
            out.println("Nœud Legio • "
                    + app.cluster.use(null, seat -> seat.node().localMember().address()));
            out.println(
                    network.trustDirectory() == null
                            ? "Lance Rostra avec --lan et le même secret sur chaque poste."
                            : "Trusted Nodes • Lance Rostra avec --lan et un profil approuvé par poste.");
        } else {
            out.println("Ouvre deux onglets puis arrête ton nœud dans Gérer les nœuds.");
        }
        options.openBrowser(link, out);
    }

    /// Finite version for the complete demo suite.
    /// @param out demo log
    public static void run(DemoOutput out) {
        try (Agora cluster = new Agora()) {
            out.step("Post a message on A and read it on B");
            var user = cluster.use("A", seat -> {
                var author = seat.forum().join("Camille", "1");
                seat.forum().post(author, "general", "Salve !");
                return author;
            });
            var message = cluster.use(
                    "B", seat -> seat.forum().state(user, "general").messages().getFirst());
            out.println(message.author().name() + " • " + message.text());
            out.step("Stop A and read the same conversation on C");
            cluster.power("A", false);
            var history =
                    cluster.use("C", seat -> seat.forum().state(user, "general").messages());
            if (!history.equals(List.of(message))) throw new AssertionError("Conversation lost");
            out.println("Message preserved on C.");
        }
    }

    /// @param port loopback HTTP port or zero for an available port
    /// @throws IOException if the local listener cannot start
    public Rostra(int port) throws IOException {
        this(port, false);
    }

    /// @param port HTTP port or zero to choose a free port
    /// @param demo include a sample conversation and three labelled automated hosts
    /// @throws IOException if the local listener cannot start
    public Rostra(int port, boolean demo) throws IOException {
        this(port, demo, null);
    }

    Rostra(int port, boolean demo, LegioConfig network) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 32);
        host = "127.0.0.1:" + server.getAddress().getPort();
        try {
            cluster = new Agora(network);
            try {
                hosts = demo && !cluster.lan() ? cluster.use("A", seat -> new Hosts(seat.forum())) : null;
            } catch (RuntimeException error) {
                cluster.close();
                throw error;
            }
        } catch (RuntimeException error) {
            server.stop(0);
            workers.close();
            throw error;
        }
        server.createContext("/", this::handle);
        server.setExecutor(workers);
        server.start();
    }

    /// @return local origin of this instance
    public String url() {
        return "http://" + host;
    }

    @Override
    public void close() {
        server.stop(0);
        workers.close();
        cluster.close();
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            var headers = exchange.getRequestHeaders();
            String path = exchange.getRequestURI().getRawPath();
            var out = exchange.getResponseHeaders();
            out.set("Cache-Control", "no-store");
            out.set("X-Content-Type-Options", "nosniff");
            out.set("Referrer-Policy", "no-referrer");
            out.set(
                    "Content-Security-Policy",
                    "default-src 'self'; img-src 'self' blob:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
            if (!List.of(host).equals(headers.get("Host"))) {
                exchange.sendResponseHeaders(403, -1);
                return;
            }
            if (exchange.getRequestMethod().equals("GET")) {
                asset(exchange, path);
                return;
            }
            if (!path.startsWith("/api/")
                    || !exchange.getRequestMethod().equals("POST")
                    || !List.of(url()).equals(headers.get("Origin"))
                    || !"1".equals(headers.getFirst("X-Rostra"))) {
                exchange.sendResponseHeaders(403, -1);
                return;
            }
            if (!slots.tryAcquire()) {
                error(exchange, 429, "Trop de demandes. Réessaie dans un instant.");
                return;
            }
            try {
                int limit = path.equals("/api/attach") ? 3 * 1024 * 1024 : 32 * 1024;
                byte[] input = exchange.getRequestBody().readNBytes(limit + 1);
                if (input.length > limit) {
                    error(exchange, 413, "Fichier ou message trop volumineux.");
                    return;
                }
                Request request = JSON.fromJson(new String(input, StandardCharsets.UTF_8), Request.class);
                if (request == null) throw new IllegalArgumentException("Requête vide.");
                if (path.equals("/api/join")) {
                    json(exchange, 200, join(request));
                    return;
                }
                String token = headers.getFirst("X-Session");
                Guest guest = token == null ? null : sessions.get(token);
                if (guest == null || System.currentTimeMillis() - guest.seen > SESSION_TTL) {
                    error(exchange, 401, "Session expirée.");
                    return;
                }
                Object result;
                synchronized (guest) {
                    guest.seen = System.currentTimeMillis();
                    if (path.equals("/api/power")) {
                        if (request.online() == null || request.node() == null)
                            throw new IllegalArgumentException("Nœud inconnu.");
                        cluster.power(request.node(), request.online());
                    }
                    result = cluster.use(guest.node, seat -> act(seat, guest, path, request));
                    if (path.equals("/api/leave")) sessions.remove(token);
                }
                if (result instanceof byte[] bytes) send(exchange, 200, "application/octet-stream", bytes);
                else json(exchange, 200, result);
            } catch (JsonParseException malformed) {
                error(exchange, 400, "Requête invalide.");
            } catch (IllegalArgumentException invalid) {
                error(exchange, 400, invalid.getMessage());
            } catch (RuntimeException failure) {
                System.getLogger(Rostra.class.getName())
                        .log(System.Logger.Level.WARNING, "Rostra request failed", failure);
                error(exchange, 503, "Le cluster est momentanément indisponible.");
            } finally {
                slots.release();
            }
        }
    }

    private synchronized Map<String, Object> join(Request r) {
        long cutoff = System.currentTimeMillis() - SESSION_TTL;
        sessions.values().removeIf(guest -> guest.seen < cutoff);
        if (sessions.size() >= 128) throw new IllegalArgumentException("Le forum est complet.");
        int number = cluster.lan() ? cluster.use(null, seat -> seat.forum().nextGuest()) : next.getAndIncrement();
        int identity = number == 0 || hosts == null ? number : number + 3;
        String name = r.name() == null
                ? NAMES[identity % NAMES.length] + (identity < NAMES.length ? "" : " " + (identity / NAMES.length + 1))
                : r.name();
        String avatar = r.avatar() == null ? Integer.toString(identity % 8 + 1) : r.avatar();
        String token = UUID.randomUUID().toString();
        Guest guest = cluster.use(
                cluster.lan() ? null : String.valueOf("ABC".charAt(number % 3)),
                seat -> new Guest(seat.forum().join(name, avatar), seat.id()));
        sessions.put(token, guest);
        return Map.of("token", token, "user", guest.user, "node", guest.node);
    }

    private Object act(Agora.Seat seat, Guest guest, String path, Request r) {
        Forum forum = seat.forum();
        User me = guest.user;
        String room = r.room();
        guest.node = seat.id();
        switch (path) {
            case "/api/state" -> {
                if (hosts != null) hosts.refresh(forum);
                var state = forum.state(me, room);

                return Map.of(
                        "state",
                        state,
                        "user",
                        me,
                        "node",
                        seat.id(),
                        "nodes",
                        cluster.topology(),
                        "hosts",
                        hosts == null ? List.of() : hosts.ids(),
                        "unread",
                        forum.unread(me, room),
                        "lan",
                        cluster.lan(),
                        "redundancy",
                        seat.node().info().redundancy());
            }
            case "/api/power" -> {}
            case "/api/route" -> {
                if (cluster.lan()) throw new IllegalArgumentException("En mode LAN, cet onglet utilise le nœud local.");
                if (cluster.topology().stream().noneMatch(n -> n.online() && n.id().equals(r.node())))
                    throw new IllegalArgumentException("Nœud indisponible.");
                guest.node = r.node();
            }
            case "/api/profile" -> guest.user = forum.rename(me, r.name(), r.avatar());
            case "/api/leave" -> forum.leave(me);
            case "/api/room" -> forum.createRoom(me, room);
            case "/api/typing" -> forum.typing(me, room);
            case "/api/post" -> forum.post(me, room, r.text());
            case "/api/poll" -> forum.poll(me, room, r.text(), r.options());
            case "/api/react" -> forum.react(me, room, r.id(), r.emoji());
            case "/api/vote" -> {
                if (r.option() == null) throw new IllegalArgumentException("Option manquante.");
                forum.vote(me, room, r.id(), r.option());
            }
            case "/api/attach" -> files.upload(seat, me, r);
            case "/api/download" -> {
                if (r.id() == null
                        || forum.state(me, room).messages().stream().noneMatch(m -> r.id().equals(m.attachment())))
                    throw new IllegalArgumentException("Fichier inaccessible.");
                return files.read(LegioFiles.on(seat.node(), "rostra"), r.id());
            }
            default -> throw new IllegalArgumentException("Action inconnue.");
        }
        if (room != null
                && room.startsWith("dm:")
                && List.of("/api/post", "/api/poll", "/api/attach").contains(path)) {
            if (hosts != null) hosts.reply(forum, me, room);
        }
        return Map.of("ok", true);
    }

    private static void error(HttpExchange exchange, int code, String message) throws IOException {
        json(exchange, code, Map.of("error", message == null ? "Requête invalide." : message));
    }

    private static void json(HttpExchange exchange, int code, Object object) throws IOException {
        send(
                exchange,
                code,
                "application/json; charset=utf-8",
                JSON.toJson(object).getBytes(StandardCharsets.UTF_8));
    }

    private static void send(HttpExchange exchange, int code, String contentType, byte[] content) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(code, content.length);
        exchange.getResponseBody().write(content);
    }

    private static void asset(HttpExchange exchange, String path) throws IOException {
        if (path.equals("/")) path = "/index.html";
        String type = switch (path) {
            case "/index.html" -> "text/html; charset=utf-8";
            case "/app.js" -> "text/javascript; charset=utf-8";
            case "/app.css" -> "text/css; charset=utf-8";
            case "/mark.svg" -> "image/svg+xml";
            case "/forum.jpg", "/portraits.jpg" -> "image/jpeg";
            default -> null;
        };
        if (type != null) {
            try (var source = Rostra.class.getResourceAsStream("/rostra" + path)) {
                if (source != null) {
                    send(exchange, 200, type, source.readAllBytes());
                    return;
                }
            }
        }
        exchange.sendResponseHeaders(404, -1);
    }

    // Local demo budget across all conversations. The bytes themselves live in Legio Files.
    private static final class Attachments {
        private long bytes;

        synchronized void upload(Agora.Seat seat, User me, Request r) {
            if (r.data() == null || r.data().length() > ((FILE_LIMIT + 2) / 3) * 4)
                throw new IllegalArgumentException("Fichier trop volumineux.");
            byte[] content;
            try {
                content = Base64.getDecoder().decode(r.data());
            } catch (IllegalArgumentException invalid) {
                throw new IllegalArgumentException("Fichier invalide.");
            }
            if (content.length == 0 || content.length > FILE_LIMIT)
                throw new IllegalArgumentException("Fichier vide ou supérieur à 2 Mio.");
            if (bytes + content.length > 32L * 1024 * 1024)
                throw new IllegalArgumentException("Les 32 Mio de cette démo sont utilisés.");
            String id = UUID.randomUUID().toString();
            LegioFiles tree = LegioFiles.on(seat.node(), "rostra");
            try {
                tree.write(id, new ByteArrayInputStream(content));
                try {
                    seat.forum().attach(me, r.room(), id, r.filename(), r.text());
                } catch (IllegalArgumentException invalid) {
                    tree.deleteIfExists(id);
                    throw invalid;
                }
                bytes += content.length;
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        byte[] read(LegioFiles tree, String id) {
            try (var input = tree.newInputStream(id)) {
                return input.readNBytes(FILE_LIMIT);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }
}
