package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Compute;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.operations.ComputeLines;
import io.fginc.legio.operations.DurableForm;
import io.fginc.legio.reports.Json;
import io.fginc.legio.workflow.WorkflowStatus;
import io.fginc.legio.workflow.Workflows;
import io.fginc.legio.workflow.yaml.WorkflowFile;
import io.fginc.legio.workflow.yaml.WorkflowFileException;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Checks and submits the workflows described in files, for the operator or a client with the {@code workflow}
 * right. A file runs no code of its own, but it reads and writes everything the members open to workflows.
 *
 * @param objects prefix of the persistent maps that keep the frozen objects, the same as for the durable batches
 */
record WorkflowsApi(LegioNode node, String objects) {
    static final String PATH = "/workflows/";
    private static final String PARAMETER = "param.";

    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String operation = ex.getRequestURI().getRawPath().substring(PATH.length());
        boolean status = operation.equals("status");
        if (!MapAccess.workflows(ex)) {
            Http.sendError(ex, 403, "Workflow files need the operator token or the workflow right");
        } else if (!status && !List.of("check", "submit").contains(operation)) {
            Http.sendError(ex, 404, "Unknown workflow operation");
        } else if (!ex.getRequestMethod().equals(status ? "GET" : "POST")) {
            ex.getResponseHeaders().set("Allow", status ? "GET" : "POST");
            Http.sendError(ex, 405, status ? "Expected GET" : "Expected POST");
        } else if (!operation.equals("check") && MemberContext.of(node).voters().isEmpty()) {
            Http.sendError(ex, 503, "Workflows need fixed voters: set LEGIO_CP_VOTERS");
        } else if (status) {
            status(ex);
        } else {
            send(ex, operation.equals("submit"));
        }
    }

    private static boolean json(HttpExchange ex) {
        return !"text".equals(Http.queryParameter(ex, "format"));
    }

    private static String mediaType(boolean json) {
        return json ? "application/json" : "text/plain";
    }

    /** The file and its values, as sent. */
    private record Sent(String file, Map<String, String> values) {
        static Sent of(List<DurableForm.Option> options) {
            String file = null;
            var values = new TreeMap<String, String>();
            for (var option : options) {
                String key = option.key();
                boolean twice;
                if (key.equals("file")) {
                    twice = file != null;
                    file = option.value();
                } else if (key.startsWith(PARAMETER)) {
                    twice = values.put(key.substring(PARAMETER.length()), option.value()) != null;
                } else {
                    throw new IllegalArgumentException("Unknown option " + key + ": expected file or param.<name>");
                }
                if (twice) throw new IllegalArgumentException(key + " is given twice");
            }
            if (file == null || file.isBlank()) throw new IllegalArgumentException("Missing file");
            return new Sent(file, values);
        }
    }

    private void send(HttpExchange ex, boolean submit) throws IOException {
        boolean json = json(ex);
        DurableBatchesApi.answer(ex, mediaType(json), () -> {
            var sent = Sent.of(DurableBatchesApi.options(ex));
            var file = WorkflowFile.parse(sent.file());
            return submit ? submit(file, sent.values(), json) : check(file, sent.values(), json);
        });
    }

    /** Everything to correct, for the {@code 400} answer. */
    static String problems(WorkflowFileException wrong) {
        var json = new Json()
                .object()
                .field("error", wrong.getMessage())
                .name("problems")
                .array();
        for (var problem : wrong.problems()) {
            json.object()
                    .field("line", problem.line())
                    .field("step", problem.step())
                    .field("message", problem.message())
                    .end();
        }
        return json.end().end().toString();
    }

    private static String check(WorkflowFile file, Map<String, String> values, boolean json) {
        String id = file.check(values);
        return json ? new Json().object().field("id", id).end().toString() : id + ": nothing to correct";
    }

    private String submit(WorkflowFile file, Map<String, String> values, boolean json) throws InterruptedException {
        var workflows = Workflows.on(node, objects);
        var receipt = workflows.submit(file.workflow(DurableBatches.on(node, objects), values));
        return ComputeLines.receipt(
                new Compute.Receipt(
                        receipt.id(), receipt.definition(), receipt.acceptedAt().toString(), receipt.created()),
                json);
    }

    private void status(HttpExchange ex) throws IOException {
        boolean json = json(ex);
        String id = Http.queryParameter(ex, "id");
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,100}")) {
            Http.sendError(ex, 400, "Expected id, the identifier of a workflow");
            return;
        }
        DurableBatchesApi.answer(ex, mediaType(json), () -> {
            var status = Workflows.on(node, objects).status(id);
            if (status == null) return null;
            return json ? json(status) : text(status);
        });
    }

    private static String json(WorkflowStatus status) {
        var json = new Json()
                .object()
                .field("id", status.id())
                .field("state", status.state().name())
                .field("acceptedAt", status.acceptedAt().toString())
                .name("steps")
                .array();
        for (var step : status.steps()) {
            json.object()
                    .field("name", step.name())
                    .field("state", step.state().name())
                    .field("attempts", step.attempts())
                    .field("error", step.error())
                    .end();
        }
        return json.end().end().toString();
    }

    private static String text(WorkflowStatus status) {
        int width = status.steps().stream()
                .mapToInt(step -> step.name().length())
                .max()
                .orElse(1);
        var text = new StringBuilder(status.id() + " " + status.state() + ", accepted " + status.acceptedAt());
        for (var step : status.steps()) {
            text.append("\n  ")
                    .append(step.name())
                    .repeat(' ', width - step.name().length());
            text.append("  ").append(step.state());
            if (step.attempts() > 1) text.append("  attempts=").append(step.attempts());
            if (step.error() != null) text.append("  ").append(step.error());
        }
        return text.toString();
    }
}
