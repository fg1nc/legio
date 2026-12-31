package io.fginc.legio.internal.node;

import io.fginc.legio.BackupInfo;
import io.fginc.legio.ClusterState;
import io.fginc.legio.RestoreMode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.MapArchive;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.MapService;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.internal.partition.Restart;
import io.fginc.legio.spi.Serializer;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/// Coordinates access to partition copies. Only this member owns the restart checks,
/// exclusive operation and passive hold. The provider owns the archive and restore plan.
final class MapBackups {
    private MapArchive provider() {
        return java.util.ServiceLoader.load(MapArchive.class, MapBackups.class.getClassLoader())
                .findFirst()
                .orElseThrow(() -> new LegioException("Map backup and restore require legio-backup on this member"))
                .forMember(serializer, persistent);
    }

    /** How long the members have to apply {@link ClusterState#PASSIVE}. */
    private static final Duration ADOPTION = Duration.ofSeconds(30);

    private final Membership membership;
    private final PartitionService partitions;
    /** The maps a backup holds: the persistent ones, not their write-behind queues. */
    private final Predicate<String> persistent;

    private final Serializer serializer;
    private final boolean persistence;
    private final int partitionCount;
    private final Duration timeout;
    private final LongSupplier millis;
    private final AtomicBoolean running = new AtomicBoolean();

    MapBackups(
            Membership membership,
            PartitionService partitions,
            Predicate<String> persistent,
            Serializer serializer,
            boolean persistence,
            int partitionCount,
            Duration timeout,
            LongSupplier millis) {
        this.membership = membership;
        this.partitions = partitions;
        this.persistent = persistent;
        this.serializer = serializer;
        this.persistence = persistence;
        this.partitionCount = partitionCount;
        this.timeout = timeout;
        this.millis = millis;
    }

    BackupInfo backup(Path dir) {
        MapArchive archive = provider();
        if (!persistence) {
            throw new IllegalStateException("No persistent map is configured: nothing to back up");
        }
        requireRunning();
        return exclusive(() -> {
            try {
                archive.prepare(dir);
            } catch (IOException e) {
                throw new IllegalStateException("Cannot back up into " + dir + ": " + e.getMessage(), e);
            }
            return passive(still -> archive.backup(
                    dir,
                    new MapArchive.Source(
                            partitionCount,
                            millis.getAsLong(),
                            timeout,
                            p -> partitions.backupCopy(p, persistent, timeout),
                            still::check)));
        });
    }

    BackupInfo restore(Path dir, RestoreMode mode) {
        MapArchive archive = provider();
        requireRunning();
        // Replaying an old write-behind queue would overwrite newer values in the external store.
        return exclusive(() -> archive.restore(
                dir,
                mode,
                new MapArchive.Target(
                        partitionCount,
                        timeout,
                        map -> MapService.queueOwner(map) == null && !persistent.test(map),
                        (p, entries) -> partitions.restore(
                                p,
                                entries.stream()
                                        .filter(e -> MapService.queueOwner(e.map()) == null)
                                        .toList(),
                                timeout))));
    }

    /** Refuses while the persistent maps restart, or have lost partitions. */
    private void requireRunning() {
        Restart restart = partitions.restart();
        if (restart == null) {
            return;
        }
        if (!restart.open()) {
            throw new IllegalStateException("The persistent maps are restarting: wait until they are served");
        }
        if (!restart.lost().isEmpty()) {
            throw new IllegalStateException("Partitions " + new TreeSet<>(restart.lost())
                    + " of the persistent maps are lost: bring their members back or accept the loss first");
        }
    }

    private interface Step<T> {
        T run() throws IOException;
    }

    private <T> T exclusive(Step<T> step) {
        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException("A backup or a restore already runs on this member");
        }
        try {
            return step.run();
        } catch (IOException e) {
            throw new LegioException("Backup files: " + e.getMessage(), e);
        } finally {
            running.set(false);
        }
    }

    /** Checks that the cluster is still passive for this backup; throws otherwise. */
    private interface Passive {
        void check();
    }

    private interface PassiveStep<T> {
        T run(Passive still) throws IOException;
    }

    /**
     * Runs {@code step} while the cluster is passive, then gives the cluster its state back. The
     * cluster is held passive on behalf of this member: should it die during the backup, the other
     * members give the cluster its state back. Refused while another member's backup holds it.
     */
    private <T> T passive(PassiveStep<T> step) throws IOException {
        ClusterState before = membership.clusterState();
        boolean hold = before != ClusterState.PASSIVE;
        if (!hold && membership.passiveHeld()) {
            throw new IllegalStateException("A backup started on another member runs: try again once it ends");
        }
        if (hold) {
            membership.holdPassive();
        }
        Passive still = () -> {
            if (hold ? !membership.holdsPassive() : membership.clusterState() != ClusterState.PASSIVE) {
                throw new IllegalStateException("The cluster state changed to " + membership.clusterState()
                        + " during the backup" + (membership.passiveHeld() ? ": another backup started" : ""));
            }
        };
        try {
            long deadline = System.nanoTime() + ADOPTION.toNanos();
            while (!membership.clusterStateAdopted()) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException(
                            "The data members did not all turn PASSIVE within " + ADOPTION.toSeconds() + " s");
                }
                sleep();
            }
            still.check();
            return step.run(still);
        } finally {
            if (hold && membership.holdsPassive()) {
                membership.setClusterState(before);
                // Return once writes are taken again everywhere; a slow member only delays the answer.
                long deadline = System.nanoTime() + ADOPTION.toNanos();
                while (!membership.clusterStateAdopted() && System.nanoTime() < deadline) {
                    sleep();
                }
            }
        }
    }

    private static void sleep() {
        try {
            Thread.sleep(20);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted while the members applied the cluster state", e);
        }
    }
}
