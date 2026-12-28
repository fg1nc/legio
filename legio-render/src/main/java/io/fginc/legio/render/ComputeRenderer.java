package io.fginc.legio.render;

import static io.fginc.legio.operations.ComputeLines.DEFAULT_LIMIT;
import static io.fginc.legio.operations.ServiceLines.quote;

import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Compute.Application;
import io.fginc.legio.operations.ComputeLines;
import io.fginc.legio.operations.ComputeLines.Page;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.operations.DurableSubmissions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/** Shared text and JSON rendering for command-line clients and server reports. */
public final class ComputeRenderer implements ComputeLines.Renderer {

    @Override
    public String count(io.fginc.legio.operations.BatchOperations.Count job, boolean json) {
        return json
                ? "{\"id\":" + quote(job.id()) + ",\"count\":" + job.count() + "}"
                : job.id() + " count=" + job.count();
    }

    private static String scalar(Compute.Cell value, boolean json) {
        if (!json) return String.valueOf(value.value());
        return switch (value.type()) {
            case TEXT -> quote(value.value());
            case NULL -> "null";
            case BOOLEAN -> value.value();
            case NUMBER -> Double.isFinite(Double.parseDouble(value.value())) ? value.value() : "null";
        };
    }

    @Override
    public String query(
            Compute compute, String map, String expression, String select, String aggregate, String group, boolean json)
            throws IOException, InterruptedException {
        List<String> bodies = new ArrayList<>();
        String cursor = null;
        do {
            Page page = query(compute, map, expression, select, aggregate, group, json, cursor, DEFAULT_LIMIT);
            bodies.add(page.body());
            cursor = page.next();
        } while (cursor != null);
        return join(bodies, json);
    }

    /** The bodies of successive pages as one: the rows of each, in order. */
    @Override
    public String join(List<String> bodies, boolean json) {
        if (bodies.size() == 1) return bodies.getFirst();
        if (!json) {
            return String.join("\n", bodies.stream().filter(b -> !b.isEmpty()).toList());
        }
        List<String> inner = bodies.stream()
                .map(b -> b.strip())
                .map(b -> b.substring(1, b.length() - 1))
                .filter(b -> !b.isEmpty())
                .toList();
        return "[" + String.join(",", inner) + "]";
    }

    /**
     * One page of a query: at most {@code limit} rows, and about {@value ComputeLines#MAX_PAGE_CHARS} characters at most
     * of them, from {@code cursor} ({@code null}: the first page). Only a page of entries is held at
     * a time, so a query of a whole map never needs its size in memory. A projection is a comma
     * separated list, an aggregate is count or function:path; an aggregate is a single page. Rows are
     * sorted within their page.
     *
     * @throws IllegalArgumentException when the query, the cursor or the limit is invalid
     */
    @Override
    public Page query(
            Compute compute,
            String map,
            String expression,
            String select,
            String aggregate,
            String group,
            boolean json,
            String cursor,
            int limit)
            throws IOException, InterruptedException {
        String[] spec = aggregate == null ? null : aggregate.split(":", 2);
        var function = spec != null
                ? Compute.Aggregate.valueOf(spec[0].toUpperCase(java.util.Locale.ROOT))
                : group == null ? null : Compute.Aggregate.COUNT;
        var plan = new Compute.Query(
                map,
                expression,
                select == null ? List.of() : List.of(select.split(",", -1)),
                function,
                spec != null && spec.length == 2 ? spec[1] : null,
                group);
        var table = compute.query(plan, cursor, limit);
        if (function != null && group == null)
            return new Page(scalar(table.rows().getFirst().values().getFirst(), json), null);
        List<String> result = new ArrayList<>();
        for (var row : table.rows()) {
            if (group != null && !json) {
                result.add(scalar(row.values().getFirst(), false) + " = "
                        + scalar(row.values().getLast(), false));
                continue;
            }
            List<String> cells = new ArrayList<>();
            for (int i = 0; i < table.columns().size(); i++) {
                String name = table.columns().get(i);
                cells.add((json ? quote(name) + ":" : name + "=")
                        + scalar(row.values().get(i), json));
            }
            result.add(json ? "{" + String.join(",", cells) + "}" : String.join(" ", cells));
        }
        result.sort(null);
        return new Page(json ? "[" + String.join(",", result) + "]" : String.join("\n", result), table.next());
    }

    @Override
    public String jobs(Compute jobs, String action, List<String> args, boolean json)
            throws IOException, InterruptedException {
        return switch (action) {
            case "jobs", "cron", "services" -> {
                var rows = new ArrayList<String>();
                for (var r : jobs.jobs()) {
                    if (action.equals("cron") && r.kind() != Compute.Kind.CRON
                            || action.equals("services") && r.kind() != Compute.Kind.SERVICE) continue;
                    rows.add(status(r, json));
                }
                yield json ? "[" + String.join(",", rows) + "]" : String.join("\n", rows);
            }
            case "batch-status" -> {
                check(args, 1);
                var job = jobs.job(args.getFirst());
                var progress = job == null ? null : ((DetachedBatches) jobs).durableProgress(job.id());
                yield progress == null ? status(job, json) : progress(progress, job.error(), json);
            }
            case "batch" -> {
                check(args, 1);
                yield batch(((DetachedBatches) jobs).batch(args.getFirst()), json);
            }
            case "batch-page" -> {
                check(args, 4);
                long index = Long.parseLong(args.get(2));
                int limit = Integer.parseInt(args.get(3));
                var page = ((DetachedBatches) jobs).batchPage(args.getFirst(), args.get(1), index, limit);
                var rows = page.stream().map(row -> renderRow(row, json)).toList();
                yield json ? "[" + String.join(",", rows) + "]" : String.join("\n", rows);
            }
            case "batch-pause", "batch-resume", "batch-cancel" -> {
                check(args, 2);
                var op = DetachedBatches.BatchAction.valueOf(action.substring(6).toUpperCase(Locale.ROOT));
                yield batch(((DetachedBatches) jobs).controlBatch(args.getFirst(), args.get(1), op), json);
            }
            case "status" -> {
                check(args, 1);
                yield status(jobs.job(args.getFirst()), json);
            }
            case "result" -> {
                check(args, 1);
                var value = jobs.result(args.getFirst());
                if (value.outputMap() == null) yield json ? quote(value.value()) : String.valueOf(value.value());
                yield json
                        ? "{\"outputMap\":" + quote(value.outputMap()) + ",\"entries\":" + value.entries() + "}"
                        : value.outputMap() + " entries=" + value.entries();
            }
            case "remove" -> {
                check(args, 1);
                yield String.valueOf(jobs.removeJob(args.getFirst()));
            }
            case "detach" -> {
                if (args.size() < 3 || args.size() > 6)
                    throw new IllegalArgumentException("Expected ID, application, task and optional grants");
                check(args, args.size());
                var grants = new java.util.HashMap<String, List<String>>();
                java.time.Duration retention = null;
                for (String arg : args.subList(3, args.size())) {
                    var pair = arg.split("=", 2);
                    if (pair.length == 2 && pair[0].equals("retain-ms") && retention == null) {
                        retention = java.time.Duration.ofMillis(Long.parseLong(pair[1]));
                        continue;
                    }
                    if (pair.length != 2
                            || !(pair[0].equals("read") || pair[0].equals("control"))
                            || grants.put(pair[0], List.of(pair[1].split(",", -1))) != null)
                        throw new IllegalArgumentException(
                                "Expected unique read=member,..., control=member,... or retain-ms=duration");
                }
                var receipt = jobs.submitDetached(
                        args.getFirst(),
                        new Compute.Task(args.get(1), args.get(2)),
                        grants.getOrDefault("read", List.of()),
                        grants.getOrDefault("control", List.of()),
                        retention == null ? java.time.Duration.ofDays(1) : retention);
                yield receipt(receipt, json);
            }
            case "cancel" -> {
                check(args, 1);
                yield String.valueOf(jobs.cancel(args.getFirst()));
            }
            case "submit", "schedule", "service" -> {
                check(args, action.equals("schedule") ? 4 : 3);
                int n = args.size();
                var task = new Compute.Task(args.get(n - 2), args.getLast());
                boolean added = switch (action) {
                    case "submit" -> jobs.submit(args.getFirst(), task);
                    case "schedule" -> jobs.schedule(args.getFirst(), args.get(1), task);
                    default -> jobs.service(args.getFirst(), task);
                };
                yield String.valueOf(added);
            }
            case "task" -> task(jobs, args, json);
            default -> throw new IllegalArgumentException("Unknown job operation");
        };
    }

    @Override
    public String receipt(Compute.Receipt receipt, boolean json) {
        return json
                ? "{\"id\":" + quote(receipt.id()) + ",\"definition\":" + quote(receipt.definition())
                        + ",\"acceptedAt\":" + quote(receipt.acceptedAt()) + ",\"created\":" + receipt.created() + "}"
                : receipt.id() + (receipt.created() ? " accepted " : " already accepted ") + receipt.acceptedAt() + " "
                        + receipt.definition();
    }

    @Override
    public String frozenMap(DurableSubmissions.FrozenMap copy, boolean json) {
        return json
                ? "{\"name\":" + quote(copy.name()) + ",\"map\":" + quote(copy.map()) + ",\"entries\":" + copy.entries()
                        + ",\"digest\":" + quote(copy.digest()) + "}"
                : copy.name() + " copy of " + copy.map() + " entries=" + copy.entries() + " " + copy.digest();
    }

    private static void check(List<String> args, int n) {
        if (args.size() != n || args.stream().anyMatch(String::isBlank))
            throw new IllegalArgumentException("Invalid job arguments");
    }

    private static String task(Compute jobs, List<String> args, boolean json) throws IOException, InterruptedException {
        if (args.size() < 3) throw new IllegalArgumentException("Missing target");
        var task = new Compute.Task(args.get(0), args.get(1));
        var target = switch (args.get(2)) {
            case "all" -> {
                check(args, 3);
                yield new Compute.Destination(Compute.Target.ALL, null, null, null);
            }
            case "member" -> {
                check(args, 4);
                yield new Compute.Destination(Compute.Target.MEMBER, args.get(3), null, null);
            }
            case "key" -> {
                check(args, 5);
                yield new Compute.Destination(Compute.Target.KEY, null, args.get(3), args.get(4));
            }
            default -> throw new IllegalArgumentException("Unknown target");
        };
        var answers = jobs.execute(task, target);
        if (target.target() != Compute.Target.ALL) {
            String result = answers.getFirst().value();
            return json ? quote(result) : String.valueOf(result);
        }
        var rows = new java.util.TreeMap<String, String>();
        for (var answer : answers) rows.put(answer.member(), answer.value());
        if (!json) return rows.toString();
        return rows.entrySet().stream()
                .map(e -> quote(e.getKey()) + ":" + quote(e.getValue()))
                .collect(Collectors.joining(",", "{", "}"));
    }

    private record Status(
            String state, String owner, long attempts, int completedSteps, int steps, long dueMillis, String error) {}

    static String progress(DetachedBatches.DurableProgress batch, String error, boolean json) {
        var safety = batch.protection();
        if (json) {
            String absent =
                    safety.absent().stream().map(voter -> quote(voter)).collect(Collectors.joining(",", "[", "]"));
            return "{\"id\":" + quote(batch.id()) + ",\"state\":" + quote(batch.state()) + ",\"owner\":"
                    + quote(batch.owner()) + ",\"attempt\":" + batch.attempt() + ",\"start\":" + batch.start()
                    + ",\"end\":" + batch.end() + ",\"saved\":" + batch.saved() + ",\"unsaved\":"
                    + known(batch.unsaved())
                    + ",\"failed\":" + batch.failed() + ",\"redone\":" + batch.redone() + ",\"written\":"
                    + known(batch.written()) + ",\"savedAt\":" + (batch.savedAt() == 0 ? "null" : batch.savedAt())
                    + ",\"output\":" + quote(batch.output()) + ",\"protection\":{\"margin\":"
                    + quote(safety.margin().name()) + ",\"copies\":" + safety.copies() + ",\"incomplete\":"
                    + safety.incomplete() + ",\"voters\":" + safety.voters() + ",\"absent\":" + absent
                    + ",\"machines\":" + safety.machines() + "},\"error\":" + quote(error) + "}";
        }
        long count = batch.end() - batch.start();
        String owner = batch.owner() == null ? "" : " on " + batch.owner();
        var lines = new ArrayList<String>();
        lines.add(batch.id() + "  " + batch.state() + owner + ", attempt " + batch.attempt());
        lines.add(line(
                "saved",
                grouped(batch.saved()) + " of " + grouped(count) + " (" + 100 * batch.saved() / count + " %)",
                "on two disks, survives a full stop"));
        if (batch.saved() < count) {
            String unsaved = batch.unsaved() < 0 ? "unknown" : grouped(batch.unsaved());
            String loss = batch.owner() == null ? "" : ": recomputed if " + batch.owner() + " stops";
            lines.add(line("at risk", unsaved, "computed, not saved yet" + loss));
        }
        lines.add(line("failed", grouped(batch.failed()), "the function threw, kept as rows"));
        lines.add(line(
                "redone",
                (batch.redone() == 0 ? "" : "up to ") + grouped(batch.redone()),
                "computed again after an interruption"));
        if (batch.saved() == count) {
            String written = batch.written() < 0 ? "unknown" : grouped(batch.written()) + " of " + grouped(count);
            lines.add(line("written", written, "copied to " + batch.output()));
        }
        String voters = safety.voters() - safety.absent().size() + " of " + safety.voters() + " voters"
                + (safety.absent().isEmpty() ? "" : " (" + String.join(", ", safety.absent()) + " absent)");
        String copies = safety.copies() + " copies"
                + (safety.incomplete() == 0 ? "" : " (" + safety.incomplete() + " partitions incomplete)");
        String margin = switch (safety.margin()) {
            case PROTECTED -> "one machine can stop";
            case NO_MARGIN -> "no further loss tolerated";
            case WAITING -> "too few machines, the batch waits";
        };
        lines.add("  protection  " + copies + ", " + voters + ": " + margin);
        if (error != null) lines.add(line("error", error, "").stripTrailing());
        return String.join("\n", lines);
    }

    private static String line(String name, String value, String meaning) {
        return String.format(Locale.ROOT, "  %-11s %-26s %s", name, value, meaning);
    }

    private static String grouped(long count) {
        return String.format(Locale.ROOT, "%,d", count).replace(',', ' ');
    }

    /** A negative count is unknown. */
    private static String known(long count) {
        return count < 0 ? "null" : Long.toString(count);
    }

    private static String batch(DetachedBatches.BatchView view, boolean json) {
        if (!json) return view.toString();
        String history = view.history().stream().map(s -> quote(s)).collect(Collectors.joining(","));
        return "{\"state\":" + quote(view.state()) + ",\"revision\":" + quote(view.revision()) + ",\"start\":"
                + view.start() + ",\"end\":" + view.end() + ",\"history\":[" + history + "]}";
    }

    private static String renderRow(DetachedBatches.BatchRow row, boolean json) {
        if (!json) return row.toString();
        return "{\"index\":" + row.index() + ",\"value\":" + quote(row.value()) + ",\"failure\":" + quote(row.failure())
                + ",\"message\":" + quote(row.message()) + "}";
    }

    private static String status(Compute.Job row, boolean json) {
        if (row == null) return json ? "null" : "unknown job";
        String id = row.id(), kind = row.kind() == null ? null : row.kind().name(), cron = row.cron();
        if (!json)
            return id + (kind == null ? "" : " " + kind) + (cron == null ? "" : " " + cron) + " "
                    + new Status(
                            row.state(),
                            row.owner(),
                            row.attempts(),
                            row.completedSteps(),
                            row.steps(),
                            row.dueMillis(),
                            row.error());
        return "{\"id\":" + quote(id) + (kind == null ? "" : ",\"kind\":" + quote(kind) + ",\"cron\":" + quote(cron))
                + ",\"state\":" + quote(row.state()) + ",\"owner\":" + quote(row.owner())
                + ",\"attempts\":" + row.attempts() + ",\"completedSteps\":" + row.completedSteps() + ",\"steps\":"
                + row.steps()
                + ",\"dueMillis\":" + row.dueMillis() + ",\"error\":" + quote(row.error()) + "}";
    }

    @Override
    public String applications(List<Application> apps, boolean json) {
        if (json)
            return apps.stream()
                    .map(app -> "{\"id\":" + quote(app.id()) + ",\"classes\":" + app.classes() + ",\"bytes\":"
                            + app.bytes() + ",\"deployedAt\":" + quote(app.deployedAt()) + "}")
                    .collect(Collectors.joining(",", "{\"applications\":[", "]}"));
        if (apps.isEmpty()) return "";
        int width = "ID".length();
        for (Application app : apps) width = Math.max(width, app.id().length());
        String format = "%-" + width + "s  %7s  %10s  %s";
        StringBuilder out = new StringBuilder(String.format(Locale.ROOT, format, "ID", "CLASSES", "BYTES", "DEPLOYED"));
        for (Application app : apps) {
            out.append('\n')
                    .append(String.format(Locale.ROOT, format, app.id(), app.classes(), app.bytes(), app.deployedAt()));
        }
        return out.toString();
    }
}
