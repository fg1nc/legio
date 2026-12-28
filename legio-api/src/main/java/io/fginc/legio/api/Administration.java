package io.fginc.legio.api;

import io.fginc.legio.api.Observation.*;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/** Privileged operations on the connected member. A target guards against addressing a restarted process. */
public interface Administration {
    enum State {
        ACTIVE,
        FROZEN,
        PASSIVE
    }

    enum Restore {
        REQUIRE_PERSISTENCE,
        ALLOW_VOLATILE_MAPS
    }

    enum IndexType {
        HASH,
        SORTED
    }

    void setClusterState(State state) throws IOException, InterruptedException;

    void setAttribute(String key, String value) throws IOException, InterruptedException;

    void acceptDataLoss() throws IOException, InterruptedException;

    /** Upload a trusted class archive. Returns false if already installed. */
    boolean deploy(String id, java.nio.file.Path jar) throws IOException, InterruptedException;

    /** A null name selects a timestamped backup on the member. */
    Backup backupMaps(String name) throws IOException, InterruptedException;

    /** Refuse a restore into volatile maps unless explicitly requested. */
    default Backup restoreMaps(String name) throws IOException, InterruptedException {
        return restoreMaps(name, Restore.REQUIRE_PERSISTENCE);
    }

    Backup restoreMaps(String name, Restore mode) throws IOException, InterruptedException;
    /** A null type drops the index. */
    void changeIndex(String map, String path, IndexType type) throws IOException, InterruptedException;

    long loadAll(String map) throws IOException, InterruptedException;

    Plan previewMaintenance(Target target) throws IOException, InterruptedException;

    Maintenance startMaintenance(Target target) throws IOException, InterruptedException;

    void resumeMember(Target target) throws IOException, InterruptedException;

    void shutdownAfterMaintenance(Target target) throws IOException, InterruptedException;

    record Backup(
            String name,
            Instant createdAt,
            int partitions,
            List<String> maps,
            long entries,
            long bytes,
            Duration took,
            String directory) {
        public Backup {
            maps = List.copyOf(maps);
        }
    }
}
