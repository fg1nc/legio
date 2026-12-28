package io.fginc.legio;

import java.util.List;

/// Read-only, best-effort CP observations. Never use these samples to decide whether to enter
/// a critical section. Observations from different voters can disagree during an election.
///
/// @param sources number of CP data members in scope, including unavailable or unsampled ones
/// @param samples replies received, at most 32 per collection
public record CpSnapshot(int sources, List<Sample> samples) {
    /// A group factory may report additional telemetry under the group lock.
    /// Called only on a leader in recent contact with a majority. Before the
    /// first command the state is null and observation must not instantiate it.
    public interface Monitor extends java.util.function.Supplier<io.fginc.legio.spi.StateMachine> {
        Group sample(CpGroupInfo info, io.fginc.legio.spi.StateMachine state);
    }

    /// Copies the list of replies.
    public CpSnapshot {
        samples = List.copyOf(samples);
    }

    /// The groups reported by one incarnation of a member.
    ///
    /// @param uuid member identifier
    /// @param generation process generation
    /// @param groups local views of the groups
    public record Sample(String uuid, long generation, List<Group> groups) {
        /// Copies the group list.
        public Sample {
            groups = List.copyOf(groups);
        }
    }

    /// A leader's recent contact with a majority. No extra Raft round is performed.
    public enum Contact {
        /// A majority responded within the election timeout.
        RECENT,
        /// The leader has lost recent majority contact.
        LOST,
        /// No leader sample or the current term is not yet committed.
        UNKNOWN
    }

    /// Per-group telemetry, sampled under the same lock as the local Raft state machine.
    ///
    /// @param info role and progress
    /// @param contact majority contact, reported only by a leader
    /// @param held number of held locks or -1 without a usable structures leader
    /// @param locks first 100 held locks, in name order
    public record Group(CpGroupInfo info, Contact contact, int held, List<HeldLock> locks) {
        /// Copies the lock list.
        public Group {
            locks = List.copyOf(locks);
        }
    }

    /// A held lock without any owner identity, session credentials or fencing token.
    ///
    /// @param name application lock name, abbreviated if longer than 128 Unicode characters
    /// @param holds number of acquisitions by its current holder
    /// @param waiting number of queued requests
    public record HeldLock(String name, int holds, int waiting) {}
}
