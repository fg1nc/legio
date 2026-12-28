package io.fginc.legio;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Where this member is in the restart of its persistent maps ({@link LegioNode#persistence()}).
 *
 * <p>After the whole cluster stopped, each member that keeps persistent maps waits for the data
 * members it ran with ({@link Phase#RECOVERING}), then holds copies again ({@link
 * Phase#WAITING}) until all of them do, and serves the persistent maps ({@link Phase#SERVING}). If
 * some do not come back within {@link LegioConfig#persistenceRecoveryTimeout()}, the persistent
 * maps are served without them, except the {@link #lostPartitions()}, whose copies were all on
 * them or on members that came back with an empty disk. Every member refuses these until one that
 * held them comes back with its data, which ends the loss, or an operator calls {@link
 * LegioNode#acceptDataLoss()}.
 *
 * @param phase          where this member is
 * @param awaitedMembers members of the cluster it ran with that are not back, as {@code host:port}
 * @param lostPartitions partitions of the persistent maps without any copy; empty unless lost
 * @param lostMembers    members that held them and did not come back with their data, as {@code host:port}
 * @param deadline       when the wait for the absent members ends
 * @param journal        the journal of this member's persistent maps; {@code null} when it keeps none
 */
public record PersistenceInfo(
        Phase phase,
        List<String> awaitedMembers,
        List<Integer> lostPartitions,
        List<String> lostMembers,
        Instant deadline,
        Journal journal) {

    /** Where a member is in the restart of its persistent maps. */
    public enum Phase {
        /** This member keeps no persistent map (lite, or none configured). */
        NONE,
        /** Waits for the members it ran with; placed in no partition. */
        RECOVERING,
        /** Holds copies; the persistent maps wait for the other members of the cluster. */
        WAITING,
        /** Serves the persistent maps (except {@link #lostPartitions()}). */
        SERVING
    }

    /**
     * The journal of this member's persistent maps on its disk, since this member started.
     *
     * @param logBytes         bytes of journal not yet folded into a snapshot, all partitions
     * @param snapshotBytes    bytes of the snapshots
     * @param syncs            syncs of the journals to the disk ({@code fsync})
     * @param syncTime         time spent in those syncs
     * @param maxSync          longest sync
     * @param snapshots        snapshots written
     * @param lastSnapshot     when the last one was written; {@code null} when none was
     * @param recoveredEntries entries read back from the disk at start
     * @param recovery         time reading them took
     */
    public record Journal(
            long logBytes,
            long snapshotBytes,
            long syncs,
            Duration syncTime,
            Duration maxSync,
            long snapshots,
            Instant lastSnapshot,
            long recoveredEntries,
            Duration recovery) {

        /// Records journal activity, synchronization timings and recovery statistics.
        ///
        /// @param logBytes bytes of journal not yet folded into a snapshot, all partitions
        /// @param snapshotBytes bytes of the snapshots
        /// @param syncs syncs of the journals to the disk (`fsync`)
        /// @param syncTime time spent in those syncs
        /// @param maxSync longest sync
        /// @param snapshots snapshots written
        /// @param lastSnapshot when the last one was written; `null` when none was
        /// @param recoveredEntries entries read back from the disk at start
        /// @param recovery time reading them took
        public Journal {
            Objects.requireNonNull(syncTime, "syncTime");
            Objects.requireNonNull(maxSync, "maxSync");
            Objects.requireNonNull(recovery, "recovery");
        }
    }

    /// Snapshots recovery progress and the lists of awaited members and lost data.
    ///
    /// @param phase where this member is
    /// @param awaitedMembers members of the cluster it ran with that are not back, as `host:port`
    /// @param lostPartitions partitions of the persistent maps without any copy; empty unless lost
    /// @param lostMembers members whose absence lost them, as `host:port`
    /// @param deadline when the wait for the absent members ends
    /// @param journal the journal of this member's persistent maps; `null` when it keeps none
    public PersistenceInfo {
        Objects.requireNonNull(phase, "phase");
        awaitedMembers = List.copyOf(awaitedMembers);
        lostPartitions = List.copyOf(lostPartitions);
        lostMembers = List.copyOf(lostMembers);
    }

    /** What a member that keeps no persistent map reports. */
    public static final PersistenceInfo NONE =
            new PersistenceInfo(Phase.NONE, List.of(), List.of(), List.of(), null, null);
}
