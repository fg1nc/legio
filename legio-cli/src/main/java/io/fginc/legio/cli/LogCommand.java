package io.fginc.legio.cli;

import io.fginc.legio.nuntius.HttpStatusException;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Locale;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.Executors;

/** A validated console request for member-local logging. */
public final class LogCommand {
    private final String member;
    private final String query;

    private LogCommand(String member, String query) {
        this.member = member;
        this.query = query;
    }

    static Command parse(Arguments args) throws UsageException {
        String level = args.get(0);
        String domain = args.get(1);
        String member = args.value(Option.MEMBER, "");
        if (args.has(Option.MEMBER) && !member.matches("[a-zA-Z0-9._-]+"))
            throw args.syntax().usage();
        String query = "";
        if (level == null || level.equals("reset")) {
            if (domain != null || args.has(Option.FOR)) throw args.syntax().usage();
            if (level != null) query = "&level=reset";
        } else {
            level = level.toLowerCase(Locale.ROOT);
            if (!level.matches("trace|debug|info|warn|error|off")
                    || domain == null
                    || !domain.matches("cluster|partition|dataset|stream|network|map|compute|raft"))
                throw new UsageException(
                        "log <trace|debug|info|warn|error|off> <cluster|partition|dataset|stream|network|map|compute|raft>");
            String time = args.value(Option.FOR, "10m");
            if (!time.matches("[1-9][0-9]{0,4}[smh]"))
                throw new UsageException("Expected duration such as 30s, 10m or 1h");
            long seconds = Duration.parse("PT" + time).toSeconds();
            if (seconds > 86400) throw new UsageException("Maximum duration is 24h");
            query = "&level=" + level + "&domain=" + domain + "&seconds=" + seconds;
        }
        var request = new LogCommand(member, query);
        return new Command.Request(client -> client.logs(request), false);
    }

    /** Run against an embedded console's membership snapshot, keyed by UUID@generation. */
    public String embedded(Map<String, String> env, Map<String, String> members)
            throws IOException, InterruptedException {
        try {
            return run(null, CommandLineParser.token(null, null, env), env, members);
        } catch (UsageException e) {
            throw new IOException("Cannot read operator token", e);
        }
    }

    String remote(URI server, String token, Map<String, String> env) throws IOException, InterruptedException {
        return run(server, token, env, new TreeMap<>());
    }

    private String run(URI server, String token, Map<String, String> env, Map<String, String> members)
            throws IOException, InterruptedException {
        try (var http = HttpClient.newBuilder()
                        .proxy(HttpClient.Builder.NO_PROXY)
                        .connectTimeout(Duration.ofSeconds(3))
                        .build();
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            if (server != null) {
                String rows = send(http, server.resolve("/cluster/logs/members"), token, false);
                for (String row : rows.lines().toList()) {
                    String[] fields = row.split("\t", -1);
                    if (fields.length != 3) throw new IOException("Invalid member list");
                    members.put(fields[0] + "@" + fields[1], fields[2]);
                }
            }
            var targets = members.keySet().stream()
                    .filter(key -> key.startsWith(member))
                    .toList();
            if (targets.isEmpty()) return member + " unavailable";
            if (!member.isEmpty() && targets.size() > 1) throw new IOException("Ambiguous member prefix");
            var results = new ArrayList<java.util.concurrent.Future<String>>();
            for (String key : targets) {
                String url = members.get(key);
                results.add(pool.submit(() -> {
                    if (url.isEmpty()) return key + " unsupported";
                    try {
                        URI origin = server != null && url.equals("local") ? server : HttpBackend.trusted(env, url);
                        if (origin == null) return key + " untrusted (LEGIO_MAINTENANCE_SERVERS)";
                        if (!key.matches("[a-zA-Z0-9._-]+@[0-9]+")) return "invalid member";
                        return key + " "
                                + send(
                                        http,
                                        origin.resolve("/cluster/logs?member=" + key + query),
                                        token,
                                        !query.isEmpty());
                    } catch (HttpStatusException e) {
                        return key + " HTTP " + e.statusCode();
                    } catch (IOException e) {
                        return key + " unavailable";
                    }
                }));
            }
            var output = new StringJoiner("\n");
            for (var result : results) {
                try {
                    output.add(result.get());
                } catch (java.util.concurrent.ExecutionException e) {
                    throw new IOException("Log request failed", e.getCause());
                }
            }
            return output.toString();
        }
    }

    private static String send(HttpClient client, URI uri, String token, boolean write)
            throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5));
        if (token != null) request.header("Authorization", "Bearer " + token);
        if (write) request.POST(HttpRequest.BodyPublishers.noBody());
        var response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) throw new HttpStatusException(response.statusCode(), response.body());
        return response.body();
    }
}
