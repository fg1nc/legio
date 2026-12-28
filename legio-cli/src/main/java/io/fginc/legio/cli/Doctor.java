package io.fginc.legio.cli;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import java.io.IOException;
import java.io.StringReader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Two read-only snapshots, one time budget. Only numbers, flags and our own messages may
 * reach the report: neither attributes and map names nor exception messages and HTTP bodies.
 */
record Doctor(ExitCode code, List<Finding> checks) {
    enum Status {
        OK,
        DEGRADED,
        UNAVAILABLE
    }

    record Finding(String name, Status status, String message) {}

    static Doctor collect(LegioClient client, Duration timeout) throws InterruptedException {
        List<Callable<JsonObject>> reads = List.of(
                () -> parse(client.reports().info(io.fginc.legio.operations.OperatorReports.Format.JSON)),
                () -> parse(client.reports()
                        .cluster(
                                io.fginc.legio.operations.OperatorReports.View.METRICS,
                                io.fginc.legio.operations.OperatorReports.Format.JSON)));
        // close() would wait for uninterruptible calls (e.g. an embedded clusterInfo().join()).
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        List<Future<JsonObject>> results;
        try {
            results = executor.invokeAll(reads, timeout.toNanos(), TimeUnit.NANOSECONDS);
        } finally {
            executor.shutdownNow();
        }
        var info = results.getFirst();
        var metrics = results.getLast();
        var checks = List.of(
                check("network", metrics, Doctor::network),
                check("copies", info, Doctor::copies),
                check("storage", metrics, Doctor::storage),
                check("memory", info, Doctor::memory),
                check("configuration", metrics, Doctor::configuration));
        ExitCode code = ExitCode.OK;
        if (results.stream().anyMatch(Doctor::refused)) code = ExitCode.AUTH;
        else if (checks.stream().anyMatch(c -> c.status == Status.UNAVAILABLE)) code = ExitCode.SERVER;
        else if (checks.stream().anyMatch(c -> c.status == Status.DEGRADED)) code = ExitCode.DEGRADED;
        return new Doctor(code, checks);
    }

    private static JsonObject parse(String document) throws IOException {
        var reader = new JsonReader(new StringReader(document));
        reader.setStrictness(Strictness.STRICT);
        var root = JsonParser.parseReader(reader).getAsJsonObject();
        if (reader.peek() != JsonToken.END_DOCUMENT) throw new IllegalArgumentException();
        return root;
    }

    private static boolean refused(Future<JsonObject> result) {
        return result.state() == Future.State.FAILED
                && result.exceptionNow() instanceof io.fginc.legio.nuntius.HttpStatusException error
                && (error.statusCode() == 401 || error.statusCode() == 403);
    }

    private static Finding check(String name, Future<JsonObject> result, Function<JsonObject, Finding> assess) {
        if (result.isCancelled())
            return new Finding(name, Status.UNAVAILABLE, "timeout. Check connectivity and retry.");
        if (refused(result)) return new Finding(name, Status.UNAVAILABLE, "access denied. Check operator rights.");
        if (result.state() == Future.State.FAILED)
            return new Finding(name, Status.UNAVAILABLE, "no valid response. Check the server address and API.");
        try {
            return assess.apply(result.resultNow());
        } catch (RuntimeException invalid) {
            // A missing or malformed field invalidates just this check, never defaults to a healthy zero.
            return new Finding(name, Status.UNAVAILABLE, "missing or invalid fields. Check the server version.");
        }
    }

    private static long count(JsonObject data, String field) {
        var value = data.getAsJsonPrimitive(field);
        if (!value.isNumber()) throw new IllegalArgumentException();
        long count = Long.parseLong(value.getAsString());
        if (count < 0) throw new IllegalArgumentException();
        return count;
    }

    private static boolean flag(JsonObject data, String field) {
        var value = data.getAsJsonPrimitive(field);
        if (!value.isBoolean()) throw new IllegalArgumentException();
        return value.getAsBoolean();
    }

    private static Finding network(JsonObject metrics) {
        long alive = count(metrics, "aliveMembers");
        long suspect = count(metrics, "suspectMembers");
        boolean ready = flag(metrics, "ready");
        String message = "node ready=" + ready + ", alive=" + alive + ", suspect=" + suspect;
        if (!ready || alive == 0 || suspect > 0)
            return new Finding(
                    "network", Status.DEGRADED, message + ". Check discovery, peer ports and probe timeouts.");
        return new Finding("network", Status.OK, message);
    }

    private static Finding copies(JsonObject info) {
        if (!flag(info, "complete"))
            return new Finding(
                    "copies",
                    Status.UNAVAILABLE,
                    "some members did not reply. Retry info before assessing redundancy.");
        long partitions = count(info, "partitionsAtRisk");
        long blocks = count(info, "blocksAtRisk");
        long backups = count(info, "backupCount");
        String counts = "partitions at risk=" + partitions + ", file blocks at risk=" + blocks;
        return switch (info.get("redundancy").getAsString()) {
            case "NO_DATA_MEMBER" -> new Finding("copies", Status.DEGRADED, "no data member. Start a non-lite node.");
            case "AT_RISK" ->
                new Finding(
                        "copies",
                        Status.DEGRADED,
                        counts + ". Check migrations and provide at least " + Math.addExact(backups, 1)
                                + " data members.");
            case "SAFE" -> {
                if (partitions != 0 || blocks != 0) throw new IllegalArgumentException();
                yield new Finding("copies", Status.OK, "backups per partition=" + backups + ", " + counts);
            }
            default -> throw new IllegalArgumentException();
        };
    }

    private static Finding storage(JsonObject metrics) {
        long phase = count(metrics, "persistencePhase");
        if (phase > 3) throw new IllegalArgumentException();
        long lost = count(metrics, "lostPartitions");
        String detail =
                "local primary bytes=" + count(metrics, "bytes") + ", backup bytes=" + count(metrics, "backupBytes")
                        + ", persistence="
                        + List.of("NONE", "RECOVERING", "WAITING", "SERVING").get((int) phase)
                        + ", lost partitions=" + lost;
        if (lost > 0 || phase == 1 || phase == 2)
            return new Finding(
                    "storage",
                    Status.DEGRADED,
                    detail + ". Run persistence and check missing members and their volumes.");
        return new Finding("storage", Status.OK, detail);
    }

    private static Finding memory(JsonObject info) {
        if (!flag(info, "complete"))
            return new Finding("memory", Status.UNAVAILABLE, "incomplete member storage. Retry info.");
        long used = 0;
        int stores = 0;
        int pressure = 0;
        var members = info.getAsJsonArray("members");
        if (members.isEmpty()) throw new IllegalArgumentException();
        for (JsonElement element : members) {
            var member = element.getAsJsonObject();
            String state = member.get("state").getAsString();
            if (state.equals("DEAD") || state.equals("LEFT")) continue;
            JsonElement memory = member.getAsJsonObject("storage").get("offHeap");
            if (memory.isJsonNull()) continue;
            stores++;
            var store = memory.getAsJsonObject();
            long bytes = count(store, "usedBytes");
            used = Math.addExact(used, bytes);
            if (store.get("maxBytes").isJsonNull()) continue;
            long max = count(store, "maxBytes");
            if (max == 0) throw new IllegalArgumentException();
            if (bytes >= max - max / 10) pressure++;
        }
        if (pressure > 0)
            return new Finding(
                    "memory",
                    Status.DEGRADED,
                    pressure + " members using >=90% of their off-heap limit. Check info and native memory capacity.");
        return new Finding("memory", Status.OK, "off-heap members=" + stores + ", used bytes=" + used);
    }

    private static Finding configuration(JsonObject metrics) {
        long missing = count(metrics, "quorumMissing");
        long degraded = count(metrics, "degradedPartitions");
        long undeclared = count(metrics, "undeclaredMembers");
        String detail = "missing quorums=" + missing + ", degraded placements=" + degraded + ", undeclared members="
                + undeclared;
        if (missing > 0 || degraded > 0 || undeclared > 0)
            return new Finding(
                    "configuration", Status.DEGRADED, detail + ". Check quorum minimums and member topology.");
        return new Finding("configuration", Status.OK, detail);
    }

    String render(boolean json) {
        String status = switch (code) {
            case OK -> "OK";
            case DEGRADED -> "DEGRADED";
            default -> "INCOMPLETE";
        };
        if (json) {
            var report = new JsonObject();
            report.addProperty("status", status);
            var results = new JsonObject();
            for (Finding check : checks) {
                var value = new JsonObject();
                value.addProperty("status", check.status.name());
                value.addProperty("message", check.message);
                results.add(check.name, value);
            }
            report.add("checks", results);
            return report.toString();
        }
        var lines = new ArrayList<String>();
        lines.add("doctor " + status);
        for (Finding check : checks) lines.add(check.name + " " + check.status + " " + check.message);
        return String.join("\n", lines);
    }
}
