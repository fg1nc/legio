package io.fginc.legio.console;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.cli.LegioClient;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

@Command(name = "log", description = "tail recent server logs (Enter stops live output)")
final class LogTail implements ConsoleCommand {
    private final Supplier<ClusterInfo> view;
    private final Supplier<ConsoleTerminal> terminal;
    private final ConsoleOutput out;
    private final Map<String, String> env;

    @Parameters(index = "0", paramLabel = "tail")
    String action;

    @Parameters(index = "1", arity = "0..1", paramLabel = "<domain>")
    String domain;

    @Option(names = "--member", description = "unique member id prefix")
    String member;

    @Option(names = "--level", description = "minimum severity")
    Severity level;

    @Option(names = "--once", description = "one snapshot")
    boolean once;

    @Option(names = "--history", description = "one page from the local alert files")
    boolean history;

    @Option(names = "--before", description = "read alert files before this UTC epoch millisecond (exclusive)")
    Long before;

    enum Severity {
        TRACE,
        DEBUG,
        INFO,
        WARN,
        ERROR
    }

    LogTail(
            Supplier<ClusterInfo> view,
            Supplier<ConsoleTerminal> terminal,
            ConsoleOutput out,
            Map<String, String> env) {
        this.view = view;
        this.terminal = terminal;
        this.out = out;
        this.env = env;
    }

    private record Row(long time, String text) {}

    private record Page(long cursor, String status, List<Row> rows) {}

    private record Position(long generation, long cursor, String failure) {}

    @Override
    public void run() throws Exception {
        if (!"tail".equals(action)) throw new IllegalArgumentException("expected log tail");
        if (domain != null && !domain.matches("[a-zA-Z0-9_-]+")) throw new IllegalArgumentException("invalid domain");
        if (before != null && before <= 0) throw new IllegalArgumentException("expected positive --before");
        String token = LegioClient.operatorToken(env);
        String filter =
                "&level=" + (level == null ? Severity.TRACE : level) + (domain == null ? "" : "&domain=" + domain);
        boolean archive = history || before != null;
        String query = archive ? filter + "&before=" + (before == null ? Long.MAX_VALUE : before) : filter;
        var input = terminal.get();
        var positions = new HashMap<String, Position>();
        try (var client = HttpClient.newBuilder()
                .proxy(HttpClient.Builder.NO_PROXY)
                .connectTimeout(Duration.ofSeconds(3))
                .build()) {
            poll(client, token, query, positions);
            if (archive || once || input == null || !input.interactive()) return;
            Thread follow = Thread.startVirtualThread(() -> {
                try {
                    while (true) {
                        Thread.sleep(1000);
                        poll(client, token, query, positions);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (Exception e) {
                    out.error("log tail stopped: " + e.getMessage());
                }
            });
            try {
                input.readLine("Enter to stop log tail > ");
            } finally {
                follow.interrupt();
                follow.join();
            }
        }
    }

    private void poll(HttpClient client, String token, String filter, Map<String, Position> positions)
            throws Exception {
        var peers = view.get().members().stream()
                .filter(peer -> peer.state() == MemberInfo.State.ALIVE || peer.state() == MemberInfo.State.SUSPECT)
                .filter(peer -> member == null || peer.member().uuid().startsWith(member))
                .toList();
        if (member != null && peers.size() != 1)
            throw new IllegalArgumentException("expected a unique member id prefix");
        var rows = new ArrayList<Row>();
        var requests = new HashMap<String, Future<Page>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var peer : peers) {
                String id = peer.member().uuid();
                Position position = positions.get(id);
                long after = position == null || position.generation != peer.generation() ? 0 : position.cursor;
                requests.put(id, pool.submit(() -> fetch(client, peer, token, filter, after)));
            }
            try {
                for (var peer : peers) {
                    String id = peer.member().uuid();
                    Page page = requests.get(id).get();
                    Position previous = positions.get(id);
                    boolean fresh = previous == null || previous.generation != peer.generation();
                    String failure = page.cursor < 0 ? page.status : null;
                    if (fresh || !java.util.Objects.equals(previous.failure, failure))
                        out.println(id + " " + page.status);
                    long cursor = failure == null ? page.cursor : fresh ? 0 : previous.cursor;
                    positions.put(id, new Position(peer.generation(), cursor, failure));
                    rows.addAll(page.rows);
                }
            } finally {
                for (var request : requests.values()) request.cancel(true);
            }
        }
        positions.keySet().retainAll(requests.keySet());
        rows.sort(Comparator.comparingLong(Row::time));
        for (var row : rows) out.println(Instant.ofEpochMilli(row.time) + " " + row.text);
    }

    private Page fetch(HttpClient client, MemberInfo peer, String token, String filter, long after)
            throws InterruptedException {
        String url = peer.attributes().get("http.url");
        if (url == null) return new Page(-1, "unsupported", List.of());
        URI origin;
        try {
            origin = LegioClient.trustedServer(env, url);
        } catch (IOException | IllegalArgumentException e) {
            return new Page(-1, "untrusted (check LEGIO_MAINTENANCE_SERVERS)", List.of());
        }
        try {
            var request = HttpRequest.newBuilder(origin.resolve("cluster/logs/recent?after=" + after + filter))
                    .timeout(Duration.ofSeconds(4))
                    .header("Authorization", "Bearer " + token)
                    .build();
            var response = client.send(
                    request,
                    HttpResponse.BodyHandlers.limiting(
                            HttpResponse.BodyHandlers.ofString(java.nio.charset.StandardCharsets.UTF_8), 1024 * 1024));
            if (response.statusCode() != 200)
                return new Page(
                        -1,
                        response.statusCode() == 404 ? "unsupported or disabled" : "HTTP " + response.statusCode(),
                        List.of());
            // Earlier servers silently ignore unknown filters and return a memory snapshot.
            if ((history || before != null)
                    && response.headers().firstValue("X-Legio-Log-File-Drops").isEmpty())
                return new Page(-1, "history unsupported", List.of());
            String id = peer.member().uuid();
            String[] lines = response.body().split("\n");
            String[] header = lines[0].split(" ");
            if (!id.equals(header[0]) || lines.length > 101) return new Page(-1, "invalid response", List.of());
            long cursor = Long.parseLong(header[1]);
            var rows = new ArrayList<Row>();
            for (int i = 1; i < lines.length; i++) {
                int space = lines[i].indexOf(' ');
                long time = Long.parseLong(lines[i].substring(0, space));
                rows.add(new Row(time, id + lines[i].substring(space).replaceAll("[\\p{Cc}\\p{Cf}]", " ")));
            }
            String status = history || before != null
                    ? "alert history since " + since(header[3])
                    : "since " + since(header[2]) + " (WARN/ERROR since " + since(header[3]) + ")";
            long drops = response.headers()
                    .firstValueAsLong("X-Legio-Log-File-Drops")
                    .orElse(0);
            if (drops > 0) status += " (file drops: " + drops + ")";
            return new Page(cursor, status, rows);
        } catch (IOException | RuntimeException e) {
            return new Page(-1, "unavailable", List.of());
        }
    }

    private static String since(String value) {
        return value.equals("0")
                ? "empty"
                : Instant.ofEpochMilli(Long.parseLong(value)).toString();
    }
}
