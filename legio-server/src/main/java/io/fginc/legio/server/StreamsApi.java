package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.reports.Json;
import io.fginc.legio.stream.api.MapChangeSource;
import io.fginc.legio.stream.api.StreamStats;
import io.fginc.legio.stream.api.Streams;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Semaphore;

/** Operator-only stream observations. No stream submission, capture or subscriber registration. */
final class StreamsApi implements HttpHandler {
    static final String PATH = "/api/observatory/streams";
    private final LegioNode node;
    private final Semaphore probes = new Semaphore(4);

    StreamsApi(LegioNode node) {
        this.node = node;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        if (ex.getRequestURI().getRawQuery() != null) {
            Http.sendError(ex, 400, "Unexpected query");
            return;
        }
        switch (ex.getRequestURI().getRawPath()) {
            case PATH -> {
                if (!Http.readOnly(ex)) return;
                String member = node.localMember().uuid();
                StreamStats stats =
                        node.service(Streams.class).map(Streams::localStats).orElse(null);
                Http.sendJson(ex, 200, counters(member, node.memberGenerations().get(member), stats));
            }
            case PATH + "/cursor" -> cursor(ex);
            default -> Http.sendError(ex, 404, "Unknown stream observation");
        }
    }

    static Json counters(String member, Long generation, StreamStats stats) {
        var json = new Json().object().field("member", member).name("generation");
        if (generation == null) json.nullValue();
        else json.value(generation.toString());
        json.name("local");
        if (stats == null) return json.nullValue().end();
        return json.object()
                .field("subtasks", stats.subtasks())
                .field("elementsIn", stats.elementsIn())
                .field("elementsOut", stats.elementsOut())
                .field("lateElements", stats.lateElements())
                .field("backpressureMs", stats.backpressureMs())
                .end()
                .end();
    }

    // Like /key, keep identifiers out of URLs and never echo them, even on failure.
    private void cursor(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equals("POST")) {
            ex.getResponseHeaders().set("Allow", "POST");
            Http.send(ex, 405, "");
            return;
        }
        byte[] body = ex.getRequestBody().readNBytes(4097);
        if (body.length > 4096) {
            Http.sendError(ex, 413, "Cursor request too large");
            return;
        }
        final String[] fields;
        final MapChangeSource<Object, Object> source;
        final int partition;
        try {
            fields = StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(ByteBuffer.wrap(body))
                    .toString()
                    .split("\n", -1);
            if (fields.length != 4 || fields[0].isBlank() || fields[1].isBlank()) throw new IllegalArgumentException();
            source = new MapChangeSource<>(fields[0], Integer.parseInt(fields[2]));
            partition = Integer.parseInt(fields[3]);
            if (partition < 0 || partition >= MemberContext.of(node).partitionCount())
                throw new IllegalArgumentException();
        } catch (IllegalArgumentException | CharacterCodingException e) {
            Http.sendError(ex, 400, "Expected map, subscriber, capacity and partition on four lines");
            return;
        }
        if (!probes.tryAcquire()) {
            Http.sendError(ex, 429, "Too many concurrent cursor probes");
            return;
        }
        MapChangeSource.Progress progress;
        try {
            progress = source.progress(node, fields[1], partition);
        } catch (IllegalArgumentException | IllegalStateException | LegioException e) {
            Http.sendError(ex, 503, "CDC position unavailable");
            return;
        } finally {
            probes.release();
        }
        Http.sendJson(ex, 200, position(progress));
    }

    // Sequence numbers may exceed JavaScript's safe integer range.
    static Json position(MapChangeSource.Progress progress) {
        var json = new Json()
                .object()
                .field(
                        "status",
                        progress.available()
                                ? "available"
                                : progress.next() < progress.oldest() ? "expired" : "discontinuity")
                .field("next", Long.toString(progress.next()))
                .field("oldest", Long.toString(progress.oldest()))
                .field("end", Long.toString(progress.end()))
                .name("lagRecords");
        if (progress.available()) json.value(Long.toString(progress.end() - progress.next()));
        else json.nullValue();
        return json.end();
    }
}
