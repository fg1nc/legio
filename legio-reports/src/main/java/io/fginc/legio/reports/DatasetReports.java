package io.fginc.legio.reports;

import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.DatasetDiagnostics;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/** Counts on a partitioned map, and cluster-wide snapshots of stage progress. */
public final class DatasetReports {
    private DatasetReports() {}

    public static String run(LegioNode node, String map, boolean distinct, boolean json) {
        io.fginc.legio.operations.BatchOperations.Count job;
        try {
            job = io.fginc.legio.operations.BatchOperations.on(node)
                    .count(
                            map,
                            distinct
                                    ? io.fginc.legio.operations.BatchOperations.Action.DISTINCT
                                    : io.fginc.legio.operations.BatchOperations.Action.COUNT);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted dataset", stopped);
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("Failed dataset", failure);
        }
        return io.fginc.legio.operations.ComputeLines.count(job, json);
    }

    /** The publication state, without decoding or displaying any application data. */
    public static String outcome(LegioNode node, String id, boolean json) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("Expected a published action id");
        var status = Datasets.on(node)
                .outcomeStatus(id)
                .orElseThrow(() -> new IllegalArgumentException("Unknown or forgotten dataset action"));
        return json
                ? new Json()
                        .object()
                        .field("id", id)
                        .field("status", status.name())
                        .end()
                        .toString()
                : id + " " + status;
    }

    /** Explicit operator read. Job listings and status polling never request a result. */
    public static Json result(LegioNode node, String id) {
        if (id == null || id.isBlank() || id.length() > 256)
            throw new IllegalArgumentException("Expected an action id");
        var publication = Datasets.on(node).outcomePreview(id);
        var json = new Json().object().field("id", id);
        if (publication.isEmpty()) return json.field("status", "NOT_RETAINED").end();
        var action = publication.get();
        return json.field("status", action.status().name())
                .field(
                        "expires",
                        action.expiresAt() == null ? null : action.expiresAt().toString())
                .field("result", (String) action.result())
                .field("outputMap", action.outputMap())
                .field("error", action.error())
                .end();
    }

    public static List<DatasetJob> select(LegioNode node, String id) {
        if (id == null) return Datasets.on(node).jobs();
        return List.of(Datasets.on(node)
                .job(id)
                .orElseThrow(() -> new IllegalArgumentException("Unknown or expired dataset job")));
    }

    /** One cluster read for both the status header and the full report. */
    public static List<DatasetDiagnostics> diagnostics(LegioNode node, String id) {
        if (id == null) return Datasets.on(node).jobDiagnostics();
        return List.of(Datasets.on(node)
                .jobDiagnostics(id)
                .orElseThrow(() -> new IllegalArgumentException("Unknown or expired dataset job")));
    }

    private static List<DatasetDiagnostics> progressOnly(List<DatasetJob> jobs) {
        return jobs.stream().map(job -> new DatasetDiagnostics(job, Map.of())).toList();
    }

    public static String render(List<DatasetJob> jobs, boolean json) {
        return renderDiagnostics(progressOnly(jobs), json);
    }

    /** Renders the console's plan and stage measurements. */
    public static String renderDiagnostics(List<DatasetDiagnostics> jobs, boolean json) {
        if (json) return diagnosticsJson(jobs).toString();
        var lines = new java.util.ArrayList<String>();
        for (var snapshot : jobs) {
            DatasetJob job = snapshot.job();
            lines.add(job.id() + " " + job.status() + " " + job.done() + "/" + job.tasks() + " coordinator="
                    + job.coordinator() + (job.error() == null ? "" : " " + job.error()));
            for (var stage : job.stages()) {
                var detail = snapshot.stages().get(stage.id());
                String incoming = detail == null || detail.parents().isEmpty() ? "" : detail.parents() + " → ";
                String plan =
                        detail == null || detail.explanation() == null ? stage.description() : detail.explanation();
                lines.add("  " + incoming + "stage " + stage.id() + " " + stage.done() + "/" + stage.tasks() + " "
                        + plan + " " + stage.doneBy());
                if (detail != null && detail.durationMicros() >= 0) {
                    var slowest = detail.slowest().stream()
                            .map(t ->
                                    "p" + t.partition() + (t.partitionCount() > 1 ? "+" + (t.partitionCount() - 1) : "")
                                            + (t.pieces() > 1 ? " piece " + (t.piece() + 1) + "/" + t.pieces() : "")
                                            + "=" + t.durationMicros() + "µs")
                            .toList();
                    lines.add("    duration=" + detail.durationMicros() + "µs shuffle=" + detail.shuffleBytes()
                            + "B received=" + detail.receivedBytes() + "B retries=" + detail.retries() + " slowest="
                            + slowest);
                }
            }
        }
        return lines.isEmpty() ? "(none)" : String.join("\n", lines);
    }
    /** The jobs as JSON. */
    public static Json jobs(List<DatasetJob> jobs) {
        return diagnosticsJson(progressOnly(jobs));
    }

    private static Json diagnosticsJson(List<DatasetDiagnostics> jobs) {
        Json json = new Json().object().name("jobs").array();
        for (var snapshot : jobs) {
            DatasetJob job = snapshot.job();
            json.object().field("id", job.id());
            if (!job.id().equals(job.actionId())) json.field("actionId", job.actionId());
            json.field("submitter", job.submitter())
                    .field("coordinator", job.coordinator())
                    .field("status", job.status().name())
                    .field("submitted", job.submitted().toString())
                    .field("updated", job.updated().toString())
                    .field("done", job.done())
                    .field("tasks", job.tasks())
                    .field("error", job.error())
                    .name("stages")
                    .array();
            for (DatasetJob.Stage stage : job.stages()) {
                json.object()
                        .field("id", stage.id())
                        .field("description", stage.description())
                        .field("partitions", stage.partitions())
                        .field("tasks", stage.tasks())
                        .field("done", stage.done())
                        .name("doneBy")
                        .array();
                stage.doneBy().entrySet().stream()
                        .sorted(Map.Entry.comparingByKey(
                                Comparator.comparing(Member::host).thenComparingInt(Member::port)))
                        .forEach(e -> json.object()
                                .field("uuid", e.getKey().uuid())
                                .field("host", e.getKey().host())
                                .field("port", e.getKey().port())
                                .field("tasks", e.getValue())
                                .end());
                json.end();
                var detail = snapshot.stages().get(stage.id());
                if (detail == null) {
                    json.end();
                    continue;
                }
                json.name("parents").array();
                detail.parents().forEach(json::value);
                json.end().field("explanation", detail.explanation());
                if (detail.durationMicros() >= 0) {
                    json.field("durationMicros", detail.durationMicros())
                            .field("shuffleBytes", detail.shuffleBytes())
                            .field("receivedBytes", detail.receivedBytes())
                            .field("retries", detail.retries())
                            .name("slowest")
                            .array();
                    for (var t : detail.slowest()) {
                        json.object()
                                .field("unit", t.unit())
                                .field("partition", t.partition())
                                .field("partitionCount", t.partitionCount())
                                .field("piece", t.piece())
                                .field("pieces", t.pieces())
                                .field("durationMicros", t.durationMicros())
                                .end();
                    }
                    json.end();
                }
                json.end();
            }
            json.end().end();
        }
        return json.end().end();
    }
}
