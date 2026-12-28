package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.Redundancy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class LogTailTest {
    @Test
    void mergesTrustedMembersAndReportsMissingSupport() throws Exception {
        var east = server("east", 200);
        var west = server("west", 100);
        try {
            var local = new Member("console", "localhost", 5701, true);
            var peers = List.of(
                    peer(local, Map.of()),
                    peer(new Member("east", "east", 5702, false), Map.of("http.url", url(east))),
                    peer(new Member("west", "west", 5703, false), Map.of("http.url", url(west))),
                    peer(
                            new Member("unknown", "unknown", 5704, false),
                            Map.of("http.url", "https://untrusted.invalid/")));
            var view = new ClusterInfo(
                    "test", "dev", 10, 1, local, false, peers, Redundancy.AT_RISK, 1, List.of(), List.of(), List.of());
            var lines = new ArrayList<String>();
            var out = new ConsoleOutput(lines::add, false);
            var command = new LogTail(
                    () -> view,
                    () -> null,
                    out,
                    Map.of("LEGIO_TOKEN", "secret", "LEGIO_MAINTENANCE_SERVERS", url(east) + "," + url(west)));
            var shell = new ConsoleShell(List.of(new CommandGroup("Console", command)), "", out);
            assertEquals(0, shell.execute("log tail --level warn partition"));
            assertTrue(lines.contains("console unsupported"), lines.toString());
            assertTrue(lines.stream().anyMatch(line -> line.startsWith("unknown untrusted")));
            assertTrue(lines.get(lines.size() - 2).endsWith("west WARN message"), lines.toString());
            assertTrue(lines.getLast().endsWith("east WARN message"));
            lines.clear();
            assertEquals(0, shell.execute("log tail --member ea --level warn --before 300 -- partition"));
            assertTrue(lines.getFirst().contains("alert history since"));
            assertTrue(lines.getLast().endsWith("east WARN message"));
            lines.clear();
            west.stop(0);
            assertEquals(0, shell.execute("log tail --member we --level warn partition"));
            assertEquals(List.of("west unavailable"), lines);
        } finally {
            east.stop(0);
            west.stop(0);
        }
    }

    private static MemberInfo peer(Member member, Map<String, String> attributes) {
        return new MemberInfo(member, member.lite(), MemberInfo.State.ALIVE, 1, 0, 0, 0, Optional.empty(), attributes);
    }

    private static String url(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/";
    }

    private static HttpServer server(String id, long time) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/cluster/logs/recent", exchange -> {
            try (exchange) {
                if (!"Bearer secret".equals(exchange.getRequestHeaders().getFirst("Authorization"))
                        || !java.util.Set.of(
                                        "after=0&level=WARN&domain=partition",
                                        "after=0&level=WARN&domain=partition&before=300")
                                .contains(exchange.getRequestURI().getQuery())) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                byte[] body = (id + " 1 0 " + time + "\n" + time + " WARN message\n").getBytes(StandardCharsets.UTF_8);
                if (exchange.getRequestURI().getQuery().endsWith("&before=300"))
                    exchange.getResponseHeaders().set("X-Legio-Log-File-Drops", "0");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        return server;
    }
}
