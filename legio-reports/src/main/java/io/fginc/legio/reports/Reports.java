package io.fginc.legio.reports;

import io.fginc.legio.Applications.Application;
import io.fginc.legio.ClusterInfo;
import java.util.List;
import java.util.function.Predicate;

/** Text tables and JSON documents without a final newline, shared by HTTP and the embedded console. */
public final class Reports {

    private Reports() {}

    /** User maps in cluster order, one printable name per completion candidate. */
    public static List<String> mapNames(ClusterInfo info, Predicate<String> readable) {
        return io.fginc.legio.MapInspection.mapNames(info, readable);
    }

    /** Deterministic order, including for a replica with a different insertion order. */
    public static String set(java.util.Set<String> values, boolean json) {
        return io.fginc.legio.operations.ServiceLines.set(
                values.stream().sorted().toList(), json);
    }

    /** Cluster state with the storage and transfers reported by each member. */
    public static String info(ClusterInfo info, boolean json) {
        return json ? InfoJson.render(info) : info.toString().stripTrailing();
    }

    /**
     * The JSON of {@link #info} for a page that polls: {@code ageMillis}, how long ago the members were asked, and no
     * {@code maps}, a list without limit that a page asks for only where it shows it.
     */
    public static String polledInfo(ClusterInfo info, long ageMillis) {
        return InfoJson.polled(info, ageMillis);
    }

    /** Deployed applications in the order supplied by the node. */
    public static String applications(List<Application> apps, boolean asJson) {
        return io.fginc.legio.operations.ComputeLines.applications(
                apps.stream()
                        .map(app -> new io.fginc.legio.api.Compute.Application(
                                app.id(),
                                app.classes(),
                                app.bytes(),
                                app.deployedAt().toString()))
                        .toList(),
                asJson);
    }

    /** The name of a backup taken without one: {@code backup-<UTC time>}, e.g. {@code backup-20261221T153000Z}. */
    public static String defaultBackupName(java.time.Instant at) {
        return io.fginc.legio.BackupInfo.defaultName(at);
    }

    /** A backup of the persistent maps as JSON, under the name it was taken or restored by. */
    public static String backup(String name, io.fginc.legio.BackupInfo info) {
        return backup(name, info, true);
    }

    public static String backup(String name, io.fginc.legio.BackupInfo info, boolean json) {
        return io.fginc.legio.operations.ServiceLines.backup(info.report(name), json);
    }

    public static String persistence(io.fginc.legio.PersistenceInfo info, boolean json) {
        if (!json) return describe(info);
        Json report = new Json().object().field("phase", info.phase().name());
        strings(report.name("awaitedMembers"), info.awaitedMembers());
        report.name("lostPartitions").array();
        info.lostPartitions().forEach(report::value);
        strings(report.end().name("lostMembers"), info.lostMembers());
        report.field("deadline", text(info.deadline()));
        journal(report.name("journal"), info.journal());
        return report.end().toString();
    }

    private static void journal(Json json, io.fginc.legio.PersistenceInfo.Journal j) {
        if (j == null) {
            json.nullValue();
            return;
        }
        json.object()
                .field("logBytes", j.logBytes())
                .field("snapshotBytes", j.snapshotBytes())
                .field("syncs", j.syncs())
                .field("syncMillis", j.syncTime().toMillis())
                .field("maxSyncMillis", j.maxSync().toMillis())
                .field("snapshots", j.snapshots())
                .field("lastSnapshot", text(j.lastSnapshot()))
                .field("recoveredEntries", j.recoveredEntries())
                .field("recoveryMillis", j.recovery().toMillis())
                .end();
    }

    private static String text(Object value) {
        return value == null ? null : value.toString();
    }

    private static void strings(Json json, List<String> values) {
        json.array();
        values.forEach(json::value);
        json.end();
    }

    /** {@code SERVING, journal 1.2 MiB + snapshots 3.4 MiB, 120 syncs (avg 4.1 ms, max 9.3 ms), ...}. */
    private static String describe(io.fginc.legio.PersistenceInfo info) {
        StringBuilder text = new StringBuilder(info.phase().name());
        if (!info.awaitedMembers().isEmpty()) {
            text.append(", waiting for ").append(String.join(" ", info.awaitedMembers()));
        }
        if (!info.lostPartitions().isEmpty()) {
            text.append(", ")
                    .append(info.lostPartitions().size())
                    .append(" partitions lost with ")
                    .append(String.join(" ", info.lostMembers()));
        }
        io.fginc.legio.PersistenceInfo.Journal j = info.journal();
        if (j != null) {
            double syncs = Math.max(1, j.syncs());
            text.append(String.format(
                    java.util.Locale.ROOT,
                    "%njournal %s + snapshots %s, %d syncs (avg %.1f ms, max %.1f ms), %d snapshots (last %s)%n"
                            + "recovered %d entries in %d ms at start",
                    FileReports.size(j.logBytes()),
                    FileReports.size(j.snapshotBytes()),
                    j.syncs(),
                    j.syncTime().toNanos() / 1e6 / syncs,
                    j.maxSync().toNanos() / 1e6,
                    j.snapshots(),
                    j.lastSnapshot() == null ? "none" : j.lastSnapshot().toString(),
                    j.recoveredEntries(),
                    j.recovery().toMillis()));
        }
        return text.toString();
    }
}
