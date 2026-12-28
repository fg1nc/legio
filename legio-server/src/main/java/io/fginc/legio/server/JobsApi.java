package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.reports.JobReports;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Only an authenticated operator may deploy or submit executable code. */
record JobsApi(LegioNode node, DurableBatchesApi durable) {
    void batch(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String operation = ex.getRequestURI().getRawPath().substring("/batches/".length());
        if (DurableBatchesApi.accepts(operation)) {
            durable.handle(ex, operation);
            return;
        }
        boolean control = List.of("pause", "resume", "cancel").contains(operation);
        if (!control && !List.of("status", "open", "page").contains(operation)) {
            Http.sendError(ex, 404, "Unknown batch operation");
            return;
        }
        if (!ex.getRequestMethod().equals(control ? "POST" : "GET")) {
            Http.sendError(ex, 405, "Unsupported method");
            return;
        }
        try {
            String id = Http.queryParameter(ex, "id");
            if (id == null) throw new IllegalArgumentException();
            MapAccess.batch(ex, id, control);
            var args = new ArrayList<String>();
            args.add(id);
            if (control || operation.equals("page")) args.add(Http.queryParameter(ex, "revision"));
            if (operation.equals("page")) {
                args.add(Http.queryParameter(ex, "index"));
                args.add(Http.queryParameter(ex, "limit"));
            }
            if (args.contains(null)) throw new IllegalArgumentException();
            String action = operation.equals("open") ? "batch" : "batch-" + operation;
            Http.send(ex, 200, JobReports.run(node, action, args, true), "application/json");
        } catch (SecurityException denied) {
            Http.sendError(ex, 403, "Forbidden");
        } catch (IllegalArgumentException invalid) {
            Http.sendError(ex, 400, "Invalid batch request");
        } catch (IllegalStateException conflict) {
            Http.sendError(ex, 409, "Refresh batch state");
        } catch (RuntimeException unavailable) {
            Http.sendError(ex, 503, "Batch unavailable");
        }
    }

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String action = ex.getRequestURI().getRawPath().substring("/compute/".length());
        boolean read = List.of("jobs", "cron", "services", "status").contains(action);
        if (!read && ex.getPrincipal() == null) {
            Http.sendError(ex, 403, "Configure an operator token");
            return;
        }
        if (!ex.getRequestMethod().equals(read ? "GET" : "POST")) {
            Http.sendError(ex, 405, "Unsupported method");
            return;
        }
        try {
            boolean json = !"text".equals(Http.queryParameter(ex, "format"));
            var args = new ArrayList<String>();
            for (String key : switch (action) {
                case "schedule" -> List.of("id", "cron", "app", "class");
                case "submit", "service" -> List.of("id", "app", "class");
                case "task" -> List.of("app", "class", "target", "member", "map", "key");
                default -> List.of("id");
            }) {
                String value = Http.queryParameter(ex, key);
                if (value != null) args.add(value);
            }
            String result;
            if (action.equals("deploy")) {
                if (args.size() != 1) throw new IllegalArgumentException();
                if ("fields".equals(Http.queryParameter(ex, "format"))) {
                    boolean created = node.applications().deployArchive(args.getFirst(), ex.getRequestBody());
                    Http.send(ex, 200, Boolean.toString(created));
                    return;
                }
                result = JobReports.deploy(node, args.getFirst(), ex.getRequestBody(), json);
            } else result = JobReports.run(node, action, args, json);
            Http.send(ex, 200, result, json ? "application/json" : "text/plain");
        } catch (IllegalArgumentException | java.util.zip.ZipException e) {
            Http.sendError(ex, 400, "Invalid job or application");
        } catch (RuntimeException e) {
            Http.sendError(ex, 409, "Job operation failed");
        }
    }
}
