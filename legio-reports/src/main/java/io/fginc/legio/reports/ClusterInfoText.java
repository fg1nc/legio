package io.fginc.legio.reports;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.MapInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.PlacementInfo;
import io.fginc.legio.QuorumInfo;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Renders a {@link ClusterInfo} as plain text: a header line, one aligned row per member, the native
 * memory of the members that keep maps off-heap, one row per map, then transfers and unknown
 * storage, if any. Labels are in English, like the logs. The per-partition detail is left out (one line per partition); it stays in {@link ClusterInfo#partitions()}.
 *
 * <pre>
 * Cluster 'shop', version 0.1.0, 271 partitions, 1 backup, redundancy SAFE
 *   MEMBER                           ROLE  STATE  PRIMARIES  BACKUPS  ENTRIES     BYTES  BACKUP ENTRIES  BACKUP BYTES  BLOCKS  BLOCK BYTES
 *   10.0.0.11:5701 (3f2a9c1e) local  data  ALIVE        136      135      512  48.0 KiB             498      46.7 KiB       2     10.0 KiB
 *   10.0.0.12:5701 (7b0d44a2)        data  ALIVE        135      136      498  46.7 KiB             512      48.0 KiB       2     10.0 KiB
 *   10.0.0.13:5701 (c91e0b5f)        lite  ALIVE          0        0        0       0 B               0           0 B       0          0 B
 *   OFF-HEAP                       USED   RESERVED    LIMIT
 *   10.0.0.11:5701 (3f2a9c1e)  61.2 KiB  128.0 KiB  1.0 GiB
 *   10.0.0.12:5701 (7b0d44a2)  59.8 KiB  128.0 KiB     none
 *   MAP     ENTRIES     BYTES
 *   orders     1010  94.7 KiB
 *   QUORUM  STATE    ON      MIN  SEEN
 *   orders  present  WRITES    2     3
 * </pre>
 *
 * <p>The quorum table lists the maps given a minimum cluster size, if any: {@code MISSING} when this
 * node sees fewer data members ({@code SEEN}) than the minimum.
 */
final class ClusterInfoText {

    private static final String UNKNOWN = "?";
    private static final String INDENT = "  ";
    private static final int MIGRATIONS_LISTED = 10;

    private ClusterInfoText() {}

    static String render(ClusterInfo info) {
        StringBuilder text = new StringBuilder();
        text.append(header(info)).append('\n');

        boolean topology = info.members().stream().anyMatch(m -> m.topology().declared());
        List<String[]> members = new ArrayList<>();
        members.add(new String[] {
            "MEMBER",
            "ROLE",
            "STATE",
            "TOPOLOGY",
            "PRIMARIES",
            "BACKUPS",
            "ENTRIES",
            "BYTES",
            "BACKUP ENTRIES",
            "BACKUP BYTES",
            "BLOCKS",
            "BLOCK BYTES"
        });
        for (MemberInfo m : info.members()) {
            MemberInfo.Storage s = m.storage().orElse(null);
            members.add(new String[] {
                address(m.member()) + (m.local() ? " local" : ""),
                m.member().lite() ? "lite" : "data",
                m.state().name(),
                m.topology().toString(),
                Integer.toString(m.primaries()),
                Integer.toString(m.backups()),
                s == null ? UNKNOWN : Long.toString(s.entries()),
                s == null ? UNKNOWN : bytes(s.bytes()),
                s == null ? UNKNOWN : Long.toString(s.backupEntries()),
                s == null ? UNKNOWN : bytes(s.backupBytes()),
                s == null ? UNKNOWN : Long.toString(s.blocks()),
                s == null ? UNKNOWN : bytes(s.blockBytes())
            });
        }
        if (!topology) {
            members.replaceAll(ClusterInfoText::withoutTopology);
        }
        table(text, members, topology ? 4 : 3);
        if (topology) {
            text.append(INDENT).append(placement(info)).append('\n');
        }
        offHeap(text, info);

        if (info.maps().isEmpty()) {
            text.append(INDENT).append("No map").append('\n');
        } else {
            List<String[]> maps = new ArrayList<>();
            maps.add(new String[] {"MAP", "ENTRIES", "BYTES"});
            for (MapInfo m : info.maps()) {
                maps.add(new String[] {m.name(), Long.toString(m.entries()), bytes(m.bytes())});
            }
            table(text, maps, 1);
        }

        if (!info.quorums().isEmpty()) {
            List<String[]> quorums = new ArrayList<>();
            quorums.add(new String[] {"QUORUM", "STATE", "ON", "MIN", "SEEN"});
            for (QuorumInfo q : info.quorums()) {
                quorums.add(new String[] {
                    q.maps(),
                    q.present() ? "present" : "MISSING",
                    q.on().name(),
                    Integer.toString(q.minClusterSize()),
                    Integer.toString(q.dataMembers())
                });
            }
            table(text, quorums, 3);
        }

        if (!info.migrations().isEmpty()) {
            text.append(INDENT)
                    .append("Transfers: ")
                    .append(plural(info.migrations().size(), "partition copy", "partition copies"))
                    .append(" in progress");
            List<MigrationInfo> shown = info.migrations()
                    .subList(0, Math.min(MIGRATIONS_LISTED, info.migrations().size()));
            String sep = ": ";
            for (MigrationInfo m : shown) {
                text.append(sep).append(m.partition()).append(" -> ").append(address(m.target()));
                sep = ", ";
            }
            if (shown.size() < info.migrations().size()) {
                text.append(", ...");
            }
            text.append('\n');
        }
        long unknown =
                info.members().stream().filter(m -> m.storage().isEmpty()).count();
        if (unknown > 0) {
            text.append(INDENT)
                    .append(UNKNOWN)
                    .append(": storage of ")
                    .append(plural(unknown, "member", "members"))
                    .append(" unknown (LegioNode.info() knows the local member only; LegioNode.clusterInfo() asks every"
                            + " member); the maps count the others only")
                    .append('\n');
        }
        return text.toString();
    }

    private static String header(ClusterInfo info) {
        String redundancy = switch (info.redundancy()) {
            case SAFE -> "SAFE";
            case AT_RISK ->
                "AT_RISK (" + atRisk(info) + " with fewer than " + plural(info.backupCount() + 1L, "copy", "copies")
                        + ")";
            case NO_DATA_MEMBER -> "NO_DATA_MEMBER (only lite members: map operations fail)";
        };
        return "Cluster '" + info.clusterName() + "', version " + info.version() + ", "
                + plural(info.partitionCount(), "partition", "partitions") + ", "
                + plural(info.backupCount(), "backup", "backups") + ", redundancy " + redundancy;
    }

    private static String atRisk(ClusterInfo info) {
        String partitions = plural(info.partitionsAtRisk(), "partition", "partitions");
        if (info.blocksAtRisk() == 0) {
            return partitions;
        }
        String blocks = plural(info.blocksAtRisk(), "file block", "file blocks");
        return info.partitionsAtRisk() == 0 ? blocks : partitions + " and " + blocks;
    }

    /** The native memory of the members that keep maps off-heap, if any. */
    private static void offHeap(StringBuilder text, ClusterInfo info) {
        List<String[]> rows = new ArrayList<>();
        rows.add(new String[] {"OFF-HEAP", "USED", "RESERVED", "LIMIT"});
        for (MemberInfo m : info.members()) {
            MemberInfo.OffHeap o = m.storage().map(MemberInfo.Storage::offHeap).orElse(MemberInfo.OffHeap.NONE);
            if (o.present()) {
                rows.add(new String[] {
                    address(m.member()),
                    bytes(o.usedBytes()),
                    bytes(o.reservedBytes()),
                    o.maxBytes() == Long.MAX_VALUE ? "none" : bytes(o.maxBytes())
                });
            }
        }
        if (rows.size() > 1) {
            table(text, rows, 1);
        }
    }

    private static String[] withoutTopology(String[] row) {
        String[] shorter = new String[row.length - 1];
        System.arraycopy(row, 0, shorter, 0, 3);
        System.arraycopy(row, 4, shorter, 3, row.length - 4);
        return shorter;
    }

    /** {@code Placement: topology-aware, 3 zones, 6 hosts, degraded: 0 partitions}, or why the topology is ignored. */
    private static String placement(ClusterInfo info) {
        PlacementInfo p = info.placement();
        String spread = plural(p.zones(), "zone", "zones")
                + (p.racks() > 0 ? ", " + plural(p.racks(), "rack", "racks") : "") + ", "
                + plural(p.hosts(), "host", "hosts");
        if (!p.undeclared().isEmpty()) {
            return "Placement: topology IGNORED, "
                    + plural(p.undeclared().size(), "data member declares", "data members declare") + " none (" + spread
                    + " declared)";
        }
        if (!p.topologyAware()) {
            return "Placement: by ranking only, no data member declares a topology";
        }
        return "Placement: topology-aware, " + spread + ", "
                + (p.degradedPartitions() == 0
                        ? "copies on distinct hosts and zones"
                        : "DEGRADED: " + plural(p.degradedPartitions(), "partition", "partitions")
                                + " with two copies on one host, rack or zone");
    }

    /** {@code host:port (uuid prefix)}; the role has its own column. */
    static String address(Member m) {
        return m.host() + ":" + m.port() + " ("
                + m.uuid().substring(0, Math.min(8, m.uuid().length())) + ")";
    }

    /** {@code 512 B}, {@code 48.0 KiB}, {@code 1.5 MiB}...: powers of 1024, one decimal. */
    static String bytes(long n) {
        if (n < 1024) {
            return n + " B";
        }
        String[] units = {"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"};
        double value = n;
        int unit = -1;
        while (value >= 1024 && unit < units.length - 1) {
            value /= 1024;
            unit++;
        }
        return String.format(Locale.ROOT, "%.1f %s", value, units[unit]);
    }

    private static String plural(long n, String one, String many) {
        return n + " " + (n == 1 ? one : many);
    }

    /** Appends {@code rows} (header first) as aligned columns: the first {@code textColumns} left, the others right. */
    private static void table(StringBuilder text, List<String[]> rows, int textColumns) {
        int[] widths = new int[rows.getFirst().length];
        for (String[] row : rows) {
            for (int c = 0; c < row.length; c++) {
                widths[c] = Math.max(widths[c], row[c].length());
            }
        }
        for (String[] row : rows) {
            StringBuilder line = new StringBuilder(INDENT);
            for (int c = 0; c < row.length; c++) {
                if (c > 0) {
                    line.append("  ");
                }
                String pad = " ".repeat(widths[c] - row[c].length());
                line.append(c < textColumns ? row[c] + pad : pad + row[c]);
            }
            text.append(line.toString().stripTrailing()).append('\n');
        }
    }
}
