package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.TcpLinkStats;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.TextEntries;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/// Handles one explicit round of direct membership pings per web console. The server mounts
/// this handler behind the same operator guard as `/info`. The embedded console requires its
/// session header. The caller supplies member IDs and the node resolves them from local state
/// before sending any pings. Each ping uses the node's probe timeout without retries.
public final class NetworkProbe implements HttpHandler {
    /// Exact path served by both consoles.
    public static final String PATH = "/api/network";
    /// Read-only sampling of one pair, resolved from the observer's membership.
    public static final String LINK = "/api/observatory/link";
    /// A read-only observation. The key stays out of URLs and response documents.
    public static final String KEY = "/api/observatory/key";
    private static final Pattern PAIR = Pattern.compile(
            "from=([A-Za-z0-9._-]{1,253})&fg=([0-9]{1,19})&to=([A-Za-z0-9._-]{1,253})&tg=([0-9]{1,19})");
    private long window = System.nanoTime();
    private int samples;
    private int keys;
    private static final int LIMIT = 8;
    private final LegioNode node;
    private final AtomicBoolean busy = new AtomicBoolean();

    /// Creates a handler with one in-flight round allowed for this console.
    ///
    /// @param node local member from which to send the pings
    public NetworkProbe(LegioNode node) {
        this.node = node;
    }

    private synchronized boolean admitSample(boolean key) {
        long now = System.nanoTime();
        if (now - window >= 1_000_000_000L) {
            samples = keys = 0;
            window = now;
        }
        if (key) {
            if (keys >= 4) return false;
            keys++;
            return true;
        }
        if (samples >= 4) return false;
        samples++;
        return true;
    }

    /// Samples a typed key, supplied as three UTF-8 lines (type, map, key).
    /// @param ex authorized HTTP exchange
    /// @throws IOException if the response cannot be sent
    public void key(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        if (!KEY.equals(ex.getRequestURI().getRawPath())) {
            error(ex, 404, "Not found");
        } else if (!"POST".equals(ex.getRequestMethod())) {
            ex.getResponseHeaders().set("Allow", "POST");
            error(ex, 405, "Expected POST");
        } else if (ex.getRequestURI().getRawQuery() != null) {
            error(ex, 400, "Unexpected query");
        } else if (!admitSample(true)) {
            error(ex, 429, "Sampling limit reached");
        } else {
            byte[] body = ex.getRequestBody().readNBytes(4097);
            if (body.length > 4096) {
                error(ex, 413, "Request too large");
                return;
            }
            try {
                String[] fields = StandardCharsets.UTF_8
                        .newDecoder()
                        .decode(ByteBuffer.wrap(body))
                        .toString()
                        .split("\n", 3);
                if (fields.length != 3) throw new IllegalArgumentException();
                String key = TextEntries.key(fields[2]);
                Object typed = switch (fields[0]) {
                    case "string" -> key;
                    case "int" -> Integer.valueOf(key);
                    case "long" -> Long.valueOf(key);
                    case "uuid" -> UUID.fromString(key);
                    default -> throw new IllegalArgumentException();
                };
                var activity = node.keyActivity(fields[1], typed).get();
                var json = new Json()
                        .object()
                        .field("partition", activity.partition())
                        .name("replicas")
                        .array();
                activity.replicas().forEach(json::value);
                json.end().name("samples").array();
                for (var sample : activity.samples()) {
                    json.object()
                            .field("uuid", sample.uuid())
                            .field("generation", sample.generation())
                            .field("series", sample.series())
                            .field("reads", sample.reads())
                            .field("writes", sample.writes())
                            .field("backups", sample.backups())
                            .end();
                }
                send(ex, 200, json.end().end());
            } catch (IllegalArgumentException | CharacterCodingException invalid) {
                error(ex, 400, "Invalid map, encrypted map or invalid key");
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                error(ex, 503, "Observation interrupted");
            } catch (ExecutionException | RuntimeException unavailable) {
                error(ex, 503, "Observation unavailable");
            }
        }
    }

    /// Reads both directions concurrently without instructing either peer to initiate a ping.
    ///
    /// @param ex authorized HTTP exchange
    /// @throws IOException if the response cannot be sent
    public void link(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String raw = ex.getRequestURI().getRawQuery();
        var pair = PAIR.matcher(raw == null ? "" : raw);
        if (!LINK.equals(ex.getRequestURI().getRawPath())) {
            error(ex, 404, "Not found");
        } else if (!"GET".equals(ex.getRequestMethod())) {
            ex.getResponseHeaders().set("Allow", "GET");
            error(ex, 405, "Expected GET");
        } else if (!pair.matches() || pair.group(1).equals(pair.group(3))) {
            error(ex, 400, "Expected two distinct members with generations");
        } else if (!admitSample(false)) {
            error(ex, 429, "Sampling limit reached");
        } else {
            try {
                String from = pair.group(1), to = pair.group(3);
                long fg = Long.parseLong(pair.group(2)), tg = Long.parseLong(pair.group(4));
                var forward = node.tcpLink(from, fg, to, tg);
                var reverse = node.tcpLink(to, tg, from, fg);
                var json = new Json().object();
                direction(json.name("forward"), forward);
                direction(json.name("reverse"), reverse);
                send(ex, 200, json.end());
            } catch (NumberFormatException invalid) {
                error(ex, 400, "Invalid generation");
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                error(ex, 503, "Observation interrupted");
            }
        }
    }

    private static void direction(Json json, CompletableFuture<TcpLinkStats> answer) throws InterruptedException {
        try {
            var s = answer.get();
            json.object()
                    .field("connection", s.connection())
                    .field("sampleMs", s.sampledNanos() / 1_000_000)
                    .field("requests", s.requests())
                    .field("sent", s.sentBytes())
                    .field("received", s.receivedBytes())
                    .field("micros", s.elapsedNanos() / 1_000)
                    .field("ageMs", s.ageMillis())
                    .end();
        } catch (ExecutionException unavailable) {
            json.nullValue();
        }
    }

    /// Accepts `POST /api/network?peers=id1,id2` for one to eight distinct current remote
    /// members. The JSON report identifies the source and each target by ID and generation.
    /// Successful pings also include elapsed microseconds measured on the source.
    ///
    /// @param ex authorized HTTP exchange
    /// @throws IOException if the response cannot be sent
    @Override
    public void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        if (!PATH.equals(ex.getRequestURI().getRawPath())) {
            error(ex, 404, "Not found");
        } else if (!"POST".equals(ex.getRequestMethod())) {
            ex.getResponseHeaders().set("Allow", "POST");
            error(ex, 405, "Expected POST");
        } else if (!busy.compareAndSet(false, true)) {
            error(ex, 429, "Probe already in progress");
        } else {
            Json report;
            try {
                try {
                    report = probe(ex.getRequestURI().getRawQuery());
                } finally {
                    // Release the slot before sending any response, including errors. A client
                    // can issue its next request before the previous exchange finishes closing.
                    busy.set(false);
                }
            } catch (IllegalArgumentException invalid) {
                error(ex, 400, "Expected 1 to 8 distinct current remote member IDs");
                return;
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                error(ex, 503, "Probe interrupted");
                return;
            } catch (RuntimeException unavailable) {
                error(ex, 503, "Probe unavailable");
                return;
            }
            send(ex, 200, report);
        }
    }

    private record Attempt(MemberInfo peer, CompletableFuture<Long> response) {}

    private Json probe(String query) throws InterruptedException {
        // Member IDs have at most 253 URL-safe ASCII characters, plus one separator.
        String prefix = "peers=";
        if (query == null || !query.startsWith(prefix) || query.length() > prefix.length() + LIMIT * 254)
            throw new IllegalArgumentException();
        var ids = Set.of(query.substring(prefix.length()).split(",", LIMIT + 1));
        if (ids.size() > LIMIT) throw new IllegalArgumentException();
        var info = node.info();
        var local =
                info.members().stream().filter(MemberInfo::local).findFirst().orElseThrow();
        var peers = info.members().stream()
                .filter(peer -> !peer.local()
                        && (peer.state() == MemberInfo.State.ALIVE || peer.state() == MemberInfo.State.SUSPECT)
                        && ids.contains(peer.member().uuid()))
                .toList();
        if (peers.size() != ids.size()) throw new IllegalArgumentException();

        var json = new Json()
                .object()
                .field("localMember", local.member().uuid())
                .field("generation", local.generation())
                .field("started", Instant.now().toString())
                .name("peers")
                .array();
        var pending = new ArrayList<Attempt>();
        for (var peer : peers) {
            // Time each ping at completion, independently of the order in which we collect them.
            long start = System.nanoTime();
            pending.add(new Attempt(peer, node.probe(peer.member()).thenApply(_ -> System.nanoTime() - start)));
        }
        for (var attempt : pending) {
            var peer = attempt.peer();
            json.object().field("uuid", peer.member().uuid()).field("generation", peer.generation());
            result(json, attempt.response());
            json.end();
        }
        return json.end().end();
    }

    private static void result(Json json, CompletableFuture<Long> response) throws InterruptedException {
        try {
            long nanos = response.get();
            json.field("status", "REACHABLE").field("elapsedMicros", nanos / 1_000);
        } catch (ExecutionException failed) {
            // Never disclose transport or peer messages.
            String reason = switch (failed.getCause()) {
                case TimeoutException e -> "TIMEOUT";
                case IllegalArgumentException e -> "MEMBER_CHANGED";
                case LegioException e -> "NO_ACK";
                default -> "FAILED";
            };
            json.field("status", reason);
        }
    }

    private static void error(HttpExchange ex, int code, String message) throws IOException {
        send(ex, code, new Json().object().field("error", message).end());
    }

    private static void send(HttpExchange ex, int code, Json report) throws IOException {
        byte[] bytes = report.toString().getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        try (ex) {
            ex.sendResponseHeaders(code, bytes.length);
            ex.getResponseBody().write(bytes);
        }
    }
}
