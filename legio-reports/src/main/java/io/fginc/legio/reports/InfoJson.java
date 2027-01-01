package io.fginc.legio.reports;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.MapInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.PlacementInfo;
import io.fginc.legio.QuorumInfo;

/**
 * A {@link ClusterInfo} as JSON, for {@code GET /info}. Members are named by uuid elsewhere in the
 * document (local member, transfers, partition replicas); an unknown storage is {@code null}, and so
 * is the {@code offHeap} of a member that keeps no map off-heap.
 *
 * <pre>{@code
 * {"cluster":"shop","version":"0.1.0","partitionCount":271,"backupCount":1,"localMember":"3f2a…",
 *  "complete":true,"redundancy":"SAFE","partitionsAtRisk":0,"blocksAtRisk":0,"reservedMembers":[],
 *  "placement":{"topologyAware":true,"degraded":false,"zones":3,"racks":0,"hosts":6,"degradedPartitions":0,"undeclared":[]},
 *  "members":[{"uuid":"3f2a…","host":"10.0.0.11","port":5701,"lite":false,"local":true,"state":"ALIVE",
 *              "generation":1797803270697,"incarnation":0,"primaries":136,"backups":135,
 *              "storage":{"entries":512,"bytes":49152,"backupEntries":498,"backupBytes":47821,"blocks":2,"blockBytes":10240,
 *                        "offHeap":{"usedBytes":62669,"reservedBytes":131072,"maxBytes":1073741824}},
 *              "attributes":{"http.url":"http://10.0.0.11:8080/"},
 *              "topology":{"zone":"eu-west-1a","rack":"","host":"node-7"}}],
 *  "migrations":[{"partition":12,"target":"7b0d…"}],
 *  "maps":[{"name":"orders","entries":1010,"bytes":96973}],
 *  "quorums":[{"maps":"orders","minClusterSize":3,"on":"WRITES","dataMembers":3,"present":true}],
 *  "partitions":[{"id":0,"replicas":["3f2a…","7b0d…"],"epoch":3,
 *                "copies":[{"member":"3f2a…","state":"ACTIVE"},{"member":"7b0d…","state":"ACTIVE"}],
 *                "load":{"bytes":8192,"operations":151}}]}
 * }</pre>
 */
final class InfoJson {

    private final Json json = new Json();

    private InfoJson() {}

    static String render(ClusterInfo info) {
        InfoJson render = new InfoJson();
        render.cluster(info, -1);
        return render.json.toString();
    }

    /** With {@code "ageMillis":120} after {@code blocksAtRisk}, and without {@code maps}. */
    static String polled(ClusterInfo info, long ageMillis) {
        InfoJson render = new InfoJson();
        render.cluster(info, ageMillis);
        return render.json.toString();
    }

    /** @param ageMillis negative for the whole document */
    private void cluster(ClusterInfo info, long ageMillis) {
        json.object()
                .field("cluster", info.clusterName())
                .field("version", info.version())
                .field("partitionCount", info.partitionCount())
                .field("backupCount", info.backupCount())
                .field("localMember", info.localMember().uuid())
                .field("complete", info.complete())
                .field("redundancy", info.redundancy().name())
                .field("partitionsAtRisk", info.partitionsAtRisk())
                .field("blocksAtRisk", info.blocksAtRisk());
        if (ageMillis >= 0) json.field("ageMillis", ageMillis);
        json.name("reservedMembers").array();
        info.reservedMembers().forEach(json::value);
        PlacementInfo placement = info.placement();
        json.end()
                .name("placement")
                .object()
                .field("topologyAware", placement.topologyAware())
                .field("degraded", placement.degraded())
                .field("zones", placement.zones())
                .field("racks", placement.racks())
                .field("hosts", placement.hosts())
                .field("degradedPartitions", placement.degradedPartitions())
                .name("undeclared")
                .array();
        placement.undeclared().forEach(m -> json.value(m.uuid()));
        json.end().end().name("members").array();
        info.members().forEach(this::member);
        json.end().name("migrations").array();
        info.migrations().forEach(this::migration);
        json.end();
        if (ageMillis < 0) {
            json.name("maps").array();
            info.maps().forEach(this::map);
            json.end();
        }
        json.name("quorums").array();
        info.quorums().forEach(this::quorum);
        json.end().name("partitions").array();
        info.partitions().forEach(this::partition);
        json.end().end();
    }

    private void member(MemberInfo m) {
        json.object()
                .field("uuid", m.member().uuid())
                .field("host", m.member().host())
                .field("port", m.member().port())
                .field("lite", m.member().lite())
                .field("local", m.local())
                .field("state", m.state().name())
                .field("generation", m.generation())
                .field("incarnation", m.incarnation())
                .field("primaries", m.primaries())
                .field("backups", m.backups())
                .name("storage");
        m.storage()
                .ifPresentOrElse(
                        s -> {
                            json.object()
                                    .field("entries", s.entries())
                                    .field("bytes", s.bytes())
                                    .field("backupEntries", s.backupEntries())
                                    .field("backupBytes", s.backupBytes())
                                    .field("blocks", s.blocks())
                                    .field("blockBytes", s.blockBytes())
                                    .name("offHeap");
                            offHeap(json, s.offHeap());
                            json.end();
                        },
                        json::nullValue);
        json.name("attributes").object();
        m.attributes().forEach(json::field);
        json.end()
                .name("topology")
                .object()
                .field("zone", m.topology().zone())
                .field("rack", m.topology().rack())
                .field("host", m.topology().host())
                .end()
                .end();
    }

    private void migration(MigrationInfo m) {
        json.object()
                .field("partition", m.partition())
                .field("target", m.target().uuid())
                .end();
    }

    private void map(MapInfo m) {
        json.object()
                .field("name", m.name())
                .field("entries", m.entries())
                .field("bytes", m.bytes())
                .end();
    }

    private void quorum(QuorumInfo q) {
        json.object()
                .field("maps", q.maps())
                .field("minClusterSize", q.minClusterSize())
                .field("on", q.on().name())
                .field("dataMembers", q.dataMembers())
                .field("present", q.present())
                .end();
    }

    private void partition(PartitionInfo p) {
        json.object().field("id", p.id()).name("replicas").array();
        for (Member replica : p.replicas()) {
            json.value(replica.uuid());
        }
        json.end().field("epoch", p.epoch()).name("copies").array();
        p.copies()
                .forEach((member, state) -> json.object()
                        .field("member", member.uuid())
                        .field("state", state.name())
                        .end());
        json.end().name("load");
        p.load()
                .ifPresentOrElse(
                        load -> json.object()
                                .field("bytes", load.bytes())
                                .field("operations", load.operations())
                                .end(),
                        json::nullValue);
        json.end();
    }

    static String section(ClusterInfo info, String name) {
        var render = new InfoJson();
        render.json.array();
        switch (name) {
            case "members" -> info.members().forEach(render::member);
            case "migrations" -> info.migrations().forEach(render::migration);
            case "partitions" -> info.partitions().forEach(render::partition);
            case "quorum" -> info.quorums().forEach(render::quorum);
            default -> throw new IllegalArgumentException("Invalid section");
        }
        return render.json.end().toString();
    }

    /** {@code null} when the member keeps no map off-heap; a {@code maxBytes} of {@code null}: no limit. */
    static void offHeap(Json json, MemberInfo.OffHeap o) {
        if (!o.present()) {
            json.nullValue();
            return;
        }
        json.object()
                .field("usedBytes", o.usedBytes())
                .field("reservedBytes", o.reservedBytes())
                .name("maxBytes");
        if (o.maxBytes() == Long.MAX_VALUE) {
            json.nullValue();
        } else {
            json.value(o.maxBytes());
        }
        json.end();
    }
}
