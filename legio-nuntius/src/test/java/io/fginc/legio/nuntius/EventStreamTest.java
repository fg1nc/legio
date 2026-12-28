package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class EventStreamTest {
    @Test
    @Timeout(10)
    void onlyCompleteFramesAdvanceTheCursorAndRevokedAccessStopsReconnection() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        server.createContext("/events/topics/a+b", ex -> {
            try (ex) {
                int call = calls.incrementAndGet();
                var headers = ex.getRequestHeaders();
                String cursor = headers.getFirst("Last-Event-ID");
                if (!"Bearer read".equals(headers.getFirst("Authorization"))
                        || !"text/event-stream".equals(headers.getFirst("Accept"))
                        || !"format=fields&capacity=4".equals(ex.getRequestURI().getQuery())
                        || !switch (call) {
                            case 1 -> cursor == null;
                            case 2 -> "6".equals(cursor);
                            case 3 -> "7".equals(cursor);
                            default -> false;
                        }) {
                    ex.sendResponseHeaders(400, -1);
                    return;
                }
                if (call == 3) {
                    ex.sendResponseHeaders(403, -1);
                    return;
                }
                String data = call == 1
                        ? ": ready\n\nid: 6\ndata: +Ng.+TUVTU0FHRQ.~.~.+c2l4.+LTE.+MA\n\n: heartbeat\n\nid: 7\ndata: partial\n"
                        : "id: 7\r\ndata: +Nw.+TUVTU0FHRQ.~.~.+c2VwdA.+LTE.+MA\r\n\r\n";
                byte[] bytes = data.getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "text/event-stream");
                ex.sendResponseHeaders(200, bytes.length);
                ex.getResponseBody().write(bytes);
            }
        });
        server.start();
        try (var client = Nuntius.connect(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()), "read")) {
            List<String> lines = new ArrayList<>();
            var denied = assertThrows(HttpStatusException.class, () -> {
                try (var feed = client.topic("a+b", 4).subscribe()) {
                    for (; ; ) {
                        var event = feed.poll();
                        if (event != null) lines.add(event.value());
                    }
                }
            });
            assertEquals(403, denied.statusCode());
            assertEquals(3, calls.get());
            assertEquals(List.of("six", "sept"), lines);
        } finally {
            server.stop(0);
        }
    }
}
