package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.cli.LegioClient;
import io.fginc.legio.reports.Reports;
import java.util.Map;

/** Runs commands directly on the member owned by the console. */
final class EmbeddedClient implements LegioClient, io.fginc.legio.operations.OperatorReports {
    private final LegioNode legio;

    @Override
    public String logs(io.fginc.legio.cli.LogCommand command) throws java.io.IOException, InterruptedException {
        var members = new java.util.TreeMap<String, String>();
        for (var info : legio.info().members())
            members.put(
                    info.member().uuid() + "@" + info.generation(),
                    info.attributes().getOrDefault("http.url", ""));
        return command.embedded(System.getenv(), members);
    }

    private final MaintenanceClient maintenance;

    EmbeddedClient(LegioNode legio) {
        this(legio, new MaintenanceClient(legio, null, true, System.getenv()));
    }

    EmbeddedClient(LegioNode legio, MaintenanceClient maintenance) {
        this.maintenance = maintenance;
        this.legio = legio;
    }

    @Override
    public io.fginc.legio.api.Legio services() {
        return legio;
    }

    @Override
    public io.fginc.legio.operations.OperatorReports reports() {
        return this;
    }

    @Override
    public String info(Format format) {
        return Reports.info(legio.clusterInfo().join(), format == Format.JSON);
    }

    @Override
    public String cluster(View view, Format format) {
        return io.fginc.legio.reports.ClusterReports.admin(
                legio, view.name().toLowerCase(java.util.Locale.ROOT), null, null, format == Format.JSON);
    }

    @Override
    public String attribute(String key, Format format) {
        return io.fginc.legio.reports.ClusterReports.admin(legio, "attribute", key, null, format == Format.JSON);
    }

    @Override
    public String maintenance(String key, MaintenanceAction action, Format format)
            throws java.io.IOException, InterruptedException {
        return maintenance(key, action, null, format);
    }

    @Override
    public String restart(String key, String heap, Format format) throws java.io.IOException, InterruptedException {
        return maintenance(key, MaintenanceAction.RESTART, java.util.Objects.requireNonNull(heap), format);
    }

    private String maintenance(String key, MaintenanceAction action, String heap, Format format)
            throws java.io.IOException, InterruptedException {
        action.validateTarget(key);
        String value = action == MaintenanceAction.STATUS ? null : action.name().toLowerCase(java.util.Locale.ROOT);
        boolean json = format == Format.JSON;
        if (key == null) throw new IllegalArgumentException("maintenance status <uuid>");
        int split = key.lastIndexOf('@');
        String uuid = value == null ? key : key.substring(0, split);
        var target = legio.info().members().stream()
                .filter(m -> m.member().uuid().equals(uuid)
                        && m.state() == io.fginc.legio.MemberInfo.State.ALIVE
                        && !m.member().lite())
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Expected a live data member"));
        if (value != null && !key.equals(uuid + "@" + target.generation()))
            throw new IllegalArgumentException("Generation changed");
        if ("stop".equals(value) || "restart".equals(value)) {
            requireReady(target.attributes(), value, System.currentTimeMillis());
        }
        return maintenance.call(uuid, target.generation(), target.attributes().get("http.url"), value, heap, json);
    }

    @Override
    public void audit(String action, boolean accepted) {
        long generation = legio.info().members().stream()
                .filter(io.fginc.legio.MemberInfo::local)
                .mapToLong(io.fginc.legio.MemberInfo::generation)
                .findFirst()
                .orElse(-1);
        org.slf4j.LoggerFactory.getLogger("io.fginc.legio.console.AdminAudit")
                .info(
                        "{}",
                        new io.fginc.legio.reports.Json()
                                .object()
                                .field("time", java.time.Instant.now().toString())
                                .field("member", legio.localMember().uuid())
                                .field("generation", generation)
                                .field("actor", "local-console")
                                .field("action", action)
                                .field("result", accepted ? "accepted" : "error")
                                .end());
    }

    // Reject stale console commands before forwarding. Only the server can authorize shutdown.
    static void requireReady(Map<String, String> attributes, String action, long now) {
        String[] report = attributes.getOrDefault("legio.maintenance", "").split("[|]", 6);
        if (!"Server".equals(attributes.get("legio.type")) || report.length != 6 || !"READY".equals(report[0]))
            throw new IllegalArgumentException("Wait for a READY server");
        long checked;
        try {
            checked = Long.parseLong(report[3]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid maintenance timestamp", e);
        }
        if (checked <= now - 10_000 || checked >= now + 10_000)
            throw new IllegalArgumentException("Wait for a fresh READY report");
        if ("restart".equals(action) && !"true".equals(attributes.get("legio.supervised")))
            throw new IllegalArgumentException("Restart requires --supervise");
    }

    @Override
    public String persistence(Format format) {
        return Reports.persistence(legio.persistence(), format == Format.JSON);
    }

    @Override
    public String outcome(String id, Format format) {
        return io.fginc.legio.reports.DatasetReports.outcome(legio, id, format == Format.JSON);
    }

    @Override
    public Progress datasets(String id, Format format) {
        var jobs = io.fginc.legio.reports.DatasetReports.diagnostics(legio, id);
        return new Progress(
                io.fginc.legio.reports.DatasetReports.renderDiagnostics(jobs, format == Format.JSON),
                jobs.size() == 1
                        && jobs.getFirst().job().status() == io.fginc.legio.dataset.api.DatasetJob.Status.RUNNING);
    }
}
