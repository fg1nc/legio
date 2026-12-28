package io.fginc.legio.reports;

import io.fginc.legio.ClusterState;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.metrics.NodeMetrics;
import java.util.ArrayList;
import java.util.Locale;
import java.util.Objects;

/** Cluster views with the same fields as info, and operations local to the contacted node. */
public final class ClusterReports {
    private ClusterReports() {}

    public static String state(LegioNode node, String value, boolean json) {
        if (value != null) node.setClusterState(ClusterState.valueOf(value.toUpperCase(Locale.ROOT)));
        String state = node.clusterState().name();
        return json ? Json.quote(state) : state;
    }

    public static String admin(LegioNode node, String action, String key, String value, boolean json) {
        if (action.equals("state")) return state(node, value, json);
        if (action.equals("attribute")) {
            if (key == null || key.isBlank()) throw new IllegalArgumentException("Expected attribute key");
            if (value != null) {
                if (key.equals("http.url") || key.startsWith("legio."))
                    throw new IllegalArgumentException("Reserved attribute");
                node.setMemberAttribute(key, value);
            }
            String result = node.memberAttributes().get(key);
            return json ? Json.quote(result) : Objects.toString(result, "(absent)");
        }
        if (action.equals("metrics")) {
            var metrics = new NodeMetrics(node);
            if (!json) return metrics.prometheus().stripTrailing();
            var s = metrics.snapshot();
            Json jsonMetrics = new Json()
                    .object()
                    .field("ready", s.ready())
                    .field("aliveMembers", s.aliveMembers())
                    .field("suspectMembers", s.suspectMembers())
                    .field("partitionsAtRisk", s.partitionsAtRisk())
                    .field("blocksAtRisk", s.blocksAtRisk())
                    .field("migrations", s.migrations())
                    .field("primaryPartitions", s.primaryPartitions())
                    .field("backupPartitions", s.backupPartitions())
                    .field("entries", s.entries())
                    .field("bytes", s.bytes())
                    .field("backupEntries", s.backupEntries())
                    .field("backupBytes", s.backupBytes())
                    .field("blocks", s.blocks())
                    .field("blockBytes", s.blockBytes())
                    .field("quorumProtected", s.quorumProtected())
                    .field("quorumMissing", s.quorumMissing())
                    .field("topologyAware", s.topologyAware())
                    .field("degradedPartitions", s.degradedPartitions())
                    .field("undeclaredMembers", s.undeclaredMembers())
                    .field("zones", s.zones())
                    .field("hosts", s.hosts())
                    .field("persistencePhase", s.persistencePhase())
                    .field("lostPartitions", s.lostPartitions())
                    .field("journal", s.journal())
                    .field("journalLogBytes", s.journalLogBytes())
                    .field("journalSnapshotBytes", s.journalSnapshotBytes())
                    .field("journalSyncs", s.journalSyncs())
                    .field("journalSyncMicros", s.journalSyncMicros())
                    .field("journalMaxSyncMicros", s.journalMaxSyncMicros())
                    .field("journalSnapshots", s.journalSnapshots())
                    .field("journalLastSnapshotMillis", s.journalLastSnapshotMillis())
                    .field("journalRecoveryMillis", s.journalRecoveryMillis())
                    .name("offHeap");
            // Metrics use zero for an unlimited store, MemberInfo uses Long.MAX_VALUE.
            var memory = s.offHeap()
                    ? new MemberInfo.OffHeap(
                            s.offHeapUsedBytes(),
                            s.offHeapReservedBytes(),
                            s.offHeapMaxBytes() == 0 ? Long.MAX_VALUE : s.offHeapMaxBytes())
                    : MemberInfo.OffHeap.NONE;
            InfoJson.offHeap(jsonMetrics, memory);
            return jsonMetrics.end().toString();
        }
        var info = node.clusterInfo().join();
        if (json) return InfoJson.section(info, action);
        var lines = new ArrayList<String>();
        switch (action) {
            case "members" ->
                info.members()
                        .forEach(m -> lines.add(m.member() + (m.local() ? " (this node)" : "") + " "
                                + (m.member().lite() ? "" : "data ") + m.state() + " " + m.attributes()));
            case "partitions" ->
                info.partitions()
                        .forEach(p -> lines.add(p.id() + " primary="
                                + p.primary().map(Object::toString).orElse("-") + " backups=" + p.backups() + " epoch="
                                + p.epoch() + " copies=" + p.copies()));
            case "migrations" -> info.migrations().forEach(m -> lines.add(m.partition() + " -> " + m.target()));
            case "quorum" ->
                info.quorums()
                        .forEach(q -> lines.add(q.maps() + " " + q.on() + " " + q.dataMembers() + "/"
                                + q.minClusterSize() + " " + (q.present() ? "present" : "missing")));
            default -> throw new IllegalArgumentException("Unknown cluster view");
        }
        return lines.isEmpty() ? "(none)" : String.join("\n", lines);
    }
}
