package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.Applications;
import io.fginc.legio.Applications.Application;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.reports.Reports;
import java.io.IOException;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The applications deployed in the cluster ({@link LegioNode#applications()}), for the operator only:
 * <ul>
 *   <li>{@code GET /applications}: {@code {"applications":[{"id":"billing-v2","classes":12,
 *       "bytes":48210,"deployedAt":"2026-12-21T10:15:30.123Z"}]}}, sorted by id; {@code ?format=text}
 *       gives an aligned table with a header line instead</li>
 *   <li>{@code DELETE /applications/{id}}: undeploys it ({@link Applications#undeploy}); 204, or 404
 *       when no application has this id. The id is percent-decoded. Without a token, only from
 *       the loopback interface.</li>
 * </ul>
 */
final class ApplicationsApi {

    private static final Logger log = LoggerFactory.getLogger(ApplicationsApi.class);
    static final String PATH = "/applications";

    private final LegioNode legio;

    ApplicationsApi(LegioNode legio) {
        this.legio = legio;
    }

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String path = ex.getRequestURI().getPath();
        try {
            if (path.equals(PATH)) {
                if (Http.readOnly(ex)) list(ex);
            } else if (path.startsWith(PATH + "/") && path.length() > PATH.length() + 1) {
                if (ex.getRequestMethod().equals("DELETE")) {
                    if (MapAccess.administrator(ex)) undeploy(ex, path.substring(PATH.length() + 1));
                } else {
                    ex.getResponseHeaders().set("Allow", "DELETE");
                    Http.sendError(ex, 405, "Expected DELETE");
                }
            } else {
                Http.sendError(ex, 404, "Not found");
            }
        } catch (LegioException e) {
            log.warn("HTTP {} {} failed", ex.getRequestMethod(), ex.getRequestURI(), e);
            Http.sendError(ex, 503, "Cluster unavailable: see the server log");
        }
    }

    private void list(HttpExchange ex) throws IOException {
        List<Application> apps = legio.applications().list();
        String query = ex.getRequestURI().getRawQuery();
        boolean text = query != null && List.of(query.split("&")).contains("format=text");
        Http.send(ex, 200, Reports.applications(apps, !text), text ? "text/plain" : "application/json");
    }

    private void undeploy(HttpExchange ex, String id) throws IOException {
        if (legio.applications().undeploy(id)) {
            log.info("Application {} undeployed over HTTP", id);
            Http.send(ex, 204, "");
        } else {
            Http.sendError(ex, 404, "No application " + id);
        }
    }
}
