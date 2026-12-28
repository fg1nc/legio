package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The dataset jobs of the cluster ({@link io.fginc.legio.dataset.api.Datasets#jobs()}), for the operator:
 * <ul>
 *   <li>{@code GET /api/datasets/jobs}: {@code {"jobs":[{"id":"...","submitter":"<uuid>",
 *       "coordinator":"<uuid>","status":"RUNNING","submitted":"2026-12-21T10:15:30.123Z",
 *       "updated":"...","done":12,"tasks":20,"error":null,"stages":[{"id":0,
 *       "description":"map 'orders' → shuffle 0 (like maps, 271 partitions)","partitions":271,
 *       "tasks":271,"done":271,"doneBy":[{"uuid":"...","host":"10.0.0.11","port":5701,"tasks":136}]}]}]}},
 *       newest first. Running jobs and the jobs finished in the last 10 minutes.</li>
 * </ul>
 */
final class DatasetsApi {

    private static final Logger log = LoggerFactory.getLogger(DatasetsApi.class);
    static final String PATH = "/api/datasets";

    private final LegioNode legio;

    DatasetsApi(LegioNode legio) {
        this.legio = legio;
    }

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String path = ex.getRequestURI().getPath();
        try {
            boolean json = !"text".equals(Http.queryParameter(ex, "format"));
            String body;
            if (path.equals(PATH + "/jobs")) {
                if (!Http.readOnly(ex)) return;
                var jobs = io.fginc.legio.reports.DatasetReports.diagnostics(legio, Http.queryParameter(ex, "id"));
                if (jobs.size() == 1)
                    ex.getResponseHeaders()
                            .set(
                                    "X-Legio-Job-State",
                                    jobs.getFirst().job().status().name());
                body = io.fginc.legio.reports.DatasetReports.renderDiagnostics(jobs, json);
            } else if (path.equals(PATH + "/result")) {
                if (!Http.readOnly(ex)) return;
                try {
                    Http.sendJson(
                            ex,
                            200,
                            io.fginc.legio.reports.DatasetReports.result(legio, Http.queryParameter(ex, "id")));
                } catch (SecurityException denied) {
                    Http.sendError(ex, 403, "Dataset action access denied");
                }
                return;
            } else if (path.equals(PATH + "/outcome")) {
                if (!Http.readOnly(ex)) return;
                try {
                    body = io.fginc.legio.reports.DatasetReports.outcome(legio, Http.queryParameter(ex, "id"), json);
                } catch (SecurityException denied) {
                    Http.sendError(ex, 403, "Dataset action access denied");
                    return;
                }
            } else if (path.equals(PATH + "/run")) {
                if (!ex.getRequestMethod().equals("POST")) {
                    Http.sendError(ex, 405, "Expected POST");
                    return;
                }
                String op = Http.queryParameter(ex, "action");
                if (!"count".equals(op) && !"distinct".equals(op))
                    throw new IllegalArgumentException("Invalid dataset action");
                body = io.fginc.legio.reports.DatasetReports.run(
                        legio, Http.queryParameter(ex, "map"), op.equals("distinct"), json);
            } else {
                Http.sendError(ex, 404, "Not found");
                return;
            }
            Http.send(ex, 200, body, json ? "application/json" : "text/plain");
        } catch (IllegalArgumentException e) {
            Http.sendError(ex, 400, "Invalid map, action or unknown job");
        } catch (IllegalStateException | LegioException e) {
            log.warn("Dataset request failed", e);
            Http.sendError(ex, 503, "Dataset unavailable");
        }
    }
}
