package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MaintenancePreview;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.reports.Json;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;

/** Only the server process listens for exit requests. The read-only web UI never sends them. */
final class MaintenanceApi {
    final CompletableFuture<Integer> exit = new CompletableFuture<>();
    private final LegioNode legio;

    MaintenanceApi(LegioNode legio) {
        this.legio = legio;
    }

    void handle(HttpExchange ex) throws IOException {
        if (!"/cluster/maintenance".equals(ex.getRequestURI().getRawPath())) {
            Http.sendError(ex, 404, "Not found");
            return;
        }
        if (!MaintenanceAccess.authorized(ex)) {
            Http.sendError(ex, 403, "Maintenance requires LEGIO_HTTP_TOKEN");
            return;
        }
        String key = Http.queryParameter(ex, "key"), action = Http.queryParameter(ex, "value");
        boolean json = !"text".equals(Http.queryParameter(ex, "format"));
        String type = json ? "application/json" : "text/plain";
        try {
            if (ex.getRequestMethod().equals("GET") && action == null) {
                Http.send(ex, 200, status(key, json), type);
                return;
            }
            boolean fields = "fields".equals(Http.queryParameter(ex, "format"));
            boolean preview = "preview".equals(action);
            if (!ex.getRequestMethod().equals(preview ? "GET" : "PUT")) {
                Http.sendError(ex, 405, preview ? "Expected GET for preview" : "Expected PUT");
                return;
            }
            int split = key == null ? -1 : key.lastIndexOf('@');
            if (split < 1 || action == null) throw new IllegalArgumentException();
            String uuid = key.substring(0, split);
            long generation = Long.parseLong(key.substring(split + 1));
            if (fields && (preview || "start".equals(action))) {
                ex.getResponseHeaders().set("Cache-Control", "no-store");
                var target = new io.fginc.legio.api.Observation.Target(uuid, generation);
                String result = preview
                        ? io.fginc.legio.api.protocol.ObservationWire.encode(
                                legio.admin().previewMaintenance(target))
                        : io.fginc.legio.api.protocol.ObservationWire.encode(
                                legio.admin().startMaintenance(target));
                Http.send(ex, 200, result);
                return;
            }
            if (preview) {
                ex.getResponseHeaders().set("Cache-Control", "no-store");
                var plan = legio.previewMaintenance(uuid, generation);
                Http.send(ex, 200, json ? previewJson(plan) : previewText(plan), type);
                return;
            }
            switch (action) {
                case "start" -> legio.startMaintenance(uuid, generation);
                case "resume" -> legio.resumeMember(uuid, generation);
                case "stop", "restart" -> {
                    boolean restart = action.equals("restart");
                    if (restart && !ServerSupervisor.supervised())
                        throw new LegioException("Restart requires --supervise");
                    legio.shutdownAfterMaintenance(uuid, generation);
                    try {
                        Http.send(ex, 200, json ? Json.quote(action) : action, type);
                    } finally {
                        exit.complete(
                                restart
                                        ? ServerSupervisor.RESTART
                                        : ServerSupervisor.supervised() ? ServerSupervisor.STOP : 0);
                    }
                    return;
                }
                default -> throw new IllegalArgumentException();
            }
            Http.send(ex, 200, status(null, json), type);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            Http.sendError(ex, 503, "Interrupted");
        } catch (IllegalArgumentException e) {
            Http.sendError(ex, 400, "Expected preview, start, resume, stop or restart with UUID@generation");
        } catch (LegioException e) {
            Http.sendError(ex, 409, e.getMessage());
        }
    }

    private static String previewJson(MaintenancePreview plan) {
        var result = new Json()
                .object()
                .field("uuid", plan.uuid())
                .field("generation", plan.generation())
                .field("checkedAt", plan.checkedAt())
                .field("feasible", plan.feasible())
                .field("reason", plan.reason())
                .name("destinations")
                .array();
        for (var d : plan.destinations()) {
            result.object()
                    .field("uuid", d.member().uuid())
                    .field("address", d.member().address().toString())
                    .field("copies", d.copies())
                    .field("primaries", d.primaries())
                    .field("liveBytes", d.liveBytes())
                    .field("blockBytes", d.blockBytes())
                    .field("nativeBytes", d.nativeBytes())
                    .end();
        }
        return result.end().end().toString();
    }

    private static String previewText(MaintenancePreview plan) {
        StringBuilder text = new StringBuilder()
                .append(plan.uuid())
                .append(' ')
                .append(plan.generation())
                .append(plan.feasible() ? " FEASIBLE" : " REFUSED " + plan.reason())
                .append(" checkedAt=")
                .append(plan.checkedAt())
                .append("\nEstimate only. No capacity reserved. Start repeats the checks.");
        for (var d : plan.destinations()) {
            text.append('\n')
                    .append(d.member().uuid())
                    .append(' ')
                    .append(d.member().address())
                    .append(" copies=")
                    .append(d.copies())
                    .append(" primaries=")
                    .append(d.primaries())
                    .append(" liveBytes=")
                    .append(d.liveBytes())
                    .append(" blockBytes=")
                    .append(d.blockBytes())
                    .append(" nativeBytes=")
                    .append(d.nativeBytes());
        }
        return text.toString();
    }

    private String status(String key, boolean json) {
        MemberInfo m = legio.info().members().stream()
                .filter(member ->
                        key == null ? member.local() : member.member().uuid().equals(key))
                .findFirst()
                .orElseThrow(() -> new LegioException("Unknown member"));
        if (m.state() != MemberInfo.State.ALIVE) throw new LegioException("Member not alive");
        var status = legio.maintenanceStatus();
        String phase = status.phase().name(), reason = status.reason();
        long partitions = status.partitions(),
                blocks = status.blocks(),
                bytes = status.blockBytes(),
                time = status.checkedAt();
        if (!m.local()) {
            // Observations forwarded by gossip never grant permission to stop a peer.
            String[] fields =
                    m.attributes().getOrDefault("legio.maintenance", "").split("[|]", 6);
            phase = fields.length == 6 ? "OBSERVED_" + fields[0] : "NOT_REPORTED";
            reason = fields.length == 6 ? fields[5] : "";
            blocks = fields.length == 6 ? Long.parseLong(fields[4]) : 0;
            partitions = fields.length == 6 ? Long.parseLong(fields[1]) : 0;
            bytes = fields.length == 6 ? Long.parseLong(fields[2]) : 0;
            time = fields.length == 6 ? Long.parseLong(fields[3]) : 0;
        }
        String id = m.member().uuid();
        if (!json)
            return id + " " + m.generation() + " " + phase + " partitions=" + partitions + " blocks=" + blocks
                    + " blockBytes=" + bytes + " checkedAt=" + time + " " + reason;
        return new Json()
                .object()
                .field("uuid", id)
                .field("generation", m.generation())
                .field("phase", phase)
                .field("partitions", partitions)
                .field("blocks", blocks)
                .field("blockBytes", bytes)
                .field("checkedAt", time)
                .field("reason", reason)
                .end()
                .toString();
    }
}
