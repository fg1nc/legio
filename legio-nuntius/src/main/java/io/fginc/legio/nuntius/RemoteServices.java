package io.fginc.legio.nuntius;

import static io.fginc.legio.nuntius.Nuntius.option;
import static io.fginc.legio.nuntius.Nuntius.segment;

import io.fginc.legio.api.Administration;
import io.fginc.legio.api.Observation;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.protocol.ObservationWire;
import java.io.IOException;
import java.util.List;
import java.util.Objects;

record RemoteServices(Nuntius client) implements Observation, Administration {
    private String get(String path) throws IOException, InterruptedException {
        return client.required("GET", path, null, null);
    }

    private String view(String name) throws IOException, InterruptedException {
        return get("/cluster/observe/" + name);
    }

    private String mapPath(String map, String operation) {
        return "/map-ops/" + segment(TextEntries.mapName(map)) + "/" + operation + "?format=fields";
    }

    public Snapshot info() throws IOException, InterruptedException {
        return ObservationWire.snapshot(view("info"));
    }

    public Snapshot clusterInfo() throws IOException, InterruptedException {
        return ObservationWire.snapshot(view("cluster"));
    }

    public Jvm jvmInfo(Target t) throws IOException, InterruptedException {
        return ObservationWire.jvm(view("jvm?uuid=" + segment(t.uuid()) + "&generation=" + t.generation()));
    }

    public Persistence persistence() throws IOException, InterruptedException {
        return ObservationWire.persistence(view("persistence"));
    }

    public Maintenance maintenanceStatus() throws IOException, InterruptedException {
        return ObservationWire.maintenance(view("maintenance"));
    }

    public List<String> mapNames() throws IOException, InterruptedException {
        return client.mapNames();
    }

    public Catalog maps() throws IOException, InterruptedException {
        return ObservationWire.catalog(get("/api/maps?details=stats&format=fields"));
    }

    public Listing page(String map, MapKind kind, Columns columns, String filter, int offset, int limit)
            throws IOException, InterruptedException {
        String base = switch (kind) {
            case REPLICATED -> "/replicated/";
            case PARTITIONED -> "/map-ops/";
        };
        String action = switch (columns) {
            case KEYS -> "/keys";
            case ENTRIES -> "/list";
        };
        return ObservationWire.listing(get(base + segment(TextEntries.mapName(map)) + action
                + "?format=fields&offset=" + offset + "&limit=" + limit + "&q="
                + java.net.URLEncoder.encode(filter, java.nio.charset.StandardCharsets.UTF_8)));
    }

    public boolean deploy(String id, java.nio.file.Path jar) throws IOException, InterruptedException {
        return client.deploy(id, jar);
    }

    public Health stats(String map) throws IOException, InterruptedException {
        return ObservationWire.health(get(mapPath(map, "stats")));
    }

    public Route route(String map, String key) throws IOException, InterruptedException {
        return ObservationWire.route(get(mapPath(map, "route") + option("key", TextEntries.key(key))));
    }

    public List<Index> indexes(String map) throws IOException, InterruptedException {
        return get(mapPath(map, "indexes")).lines().map(ObservationWire::index).toList();
    }

    public void changeIndex(String map, String path, IndexType type) throws IOException, InterruptedException {
        client.required(
                type == null ? "DELETE" : "PUT",
                mapPath(map, "indexes")
                        + option("path", Objects.requireNonNull(path))
                        + option("type", type == null ? null : type.name()),
                null,
                null);
    }

    public long loadAll(String map) throws IOException, InterruptedException {
        return Long.parseLong(client.persistentOperation(mapPath(map, "load")));
    }

    public void setClusterState(State state) throws IOException, InterruptedException {
        client.required("PUT", "/cluster/state?format=text" + option("value", state.name()), null, null);
    }

    public void setAttribute(String key, String value) throws IOException, InterruptedException {
        client.required(
                "PUT",
                "/cluster/attribute?format=text" + option("key", Objects.requireNonNull(key))
                        + option("value", Objects.requireNonNull(value)),
                null,
                null);
    }

    public void acceptDataLoss() throws IOException, InterruptedException {
        client.required("POST", "/cluster/persistence/accept-loss", null, null);
    }

    public Backup backupMaps(String name) throws IOException, InterruptedException {
        return ObservationWire.backup(
                client.persistentOperation("/cluster/persistence/backup?format=fields" + option("name", name)));
    }

    public Backup restoreMaps(String name, Restore mode) throws IOException, InterruptedException {
        return ObservationWire.backup(client.persistentOperation(
                "/cluster/persistence/restore?format=fields&name=" + segment(name) + "&mode=" + mode.name()));
    }

    private String maintenance(Target t, String action) throws IOException, InterruptedException {
        return client.required(
                action.equals("preview") ? "GET" : "PUT",
                "/cluster/maintenance?format=fields" + option("key", t.uuid() + "@" + t.generation())
                        + option("value", action),
                null,
                null);
    }

    public Plan previewMaintenance(Target t) throws IOException, InterruptedException {
        return ObservationWire.plan(maintenance(t, "preview"));
    }

    public Maintenance startMaintenance(Target t) throws IOException, InterruptedException {
        return ObservationWire.maintenance(maintenance(t, "start"));
    }

    public void resumeMember(Target t) throws IOException, InterruptedException {
        maintenance(t, "resume");
    }

    public void shutdownAfterMaintenance(Target t) throws IOException, InterruptedException {
        maintenance(t, "stop");
    }
}
