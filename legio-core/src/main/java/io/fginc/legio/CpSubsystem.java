package io.fginc.legio;

import io.fginc.legio.api.Codec;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.internal.node.Node;
import java.util.List;

/**
 * Strongly consistent structures, kept by Raft among the CP members of the cluster: they stay
 * correct through crashes and network partitions, at the price of needing a majority of the CP
 * members to answer. The rest of Legio favours availability (AP); use these where two members must
 * never disagree, such as a lock that guards an external resource.
 *
 * <p>Off by default. Install {@code legio-cp} on all voters and callers for user structures. Give the cluster at least three CP members ({@code cpMemberCount} in {@link
 * LegioConfig}); every member, CP member or not, can then use the structures. While the subsystem is
 * off, each method throws {@link IllegalStateException}.
 *
 * <p>Get it with {@link LegioNode#cp()}.
 */
public final class CpSubsystem {

    private final Node node;

    CpSubsystem(Node node) {
        this.node = node;
    }

    /// {@return whether the cluster runs the CP subsystem (at least three CP members configured)}
    public boolean enabled() {
        return node.raftGroups() != null;
    }

    // --- Raft ---

    /// {@return the Raft groups of the CP subsystem as this member sees them: their leader, CP members and
    /// progress} Answers from memory, without network. Empty while the subsystem is off; a group appears
    /// once a structure of its kind is used, or at start for the structures registered by every member.
    public List<CpGroupInfo> groups() {
        return node.cpGroups();
    }

    /// Collects read-only monitoring samples without acquiring a lock, opening a session or
    /// submitting a Raft command. Missing replies lower coverage, never imply an absent leader.
    ///
    /// @param includePeers whether to poll CP data members over the cluster transport instead of
    ///     observing only this member
    /// @return the available views, with the number of sources in scope
    public java.util.concurrent.CompletableFuture<CpSnapshot> observe(boolean includePeers) {
        return node.observeCp(includePeers);
    }

    // --- locks, atomic longs, semaphores ---

    private MemberConsensus provider;

    void bind(MemberContext member) {
        if (!enabled()) return;
        provider = java.util.ServiceLoader.load(MemberConsensus.class, CpSubsystem.class.getClassLoader())
                .findFirst()
                .orElse(null);
        if (provider != null)
            provider.bind(
                    member,
                    node.raftGroups()::group,
                    node.config().cpSessionTtl(),
                    node.config().operationTimeout(),
                    node::randomLong);
    }

    private MemberConsensus provider() {
        if (!enabled())
            throw new IllegalStateException(
                    "The CP subsystem is off: give the cluster at least three CP members (cpMemberCount)");
        if (provider == null)
            throw new io.fginc.legio.api.LegioException(
                    "CP structures require legio-cp on the callers and all CP voters");
        return provider;
    }

    io.fginc.legio.api.Coordination openSession(java.time.Duration lease) {
        return provider().openSession(lease);
    }

    /** The types of objects that the CP members keep, none while the subsystem is off. */
    java.util.List<io.fginc.legio.spi.ObjectFamily> objects() {
        return provider == null ? java.util.List.of() : provider.objects();
    }

    void close() {
        if (provider != null) provider.close();
    }

    /// The fenced lock `name`, shared by every member; see [FencedLock] for how to use its fencing tokens.
    ///
    /// @param name shared name used to obtain this primitive
    /// @return a handle to the named fenced lock
    /// @throws IllegalArgumentException if the name takes more than 65,535 bytes
    /// @throws IllegalStateException while the subsystem is off
    public FencedLock lock(String name) {
        return provider().lock(name);
    }

    /// The atomic long `name`, shared by every member, 0 until changed.
    ///
    /// @param name shared name used to obtain this primitive
    /// @return a handle to the named consensus-backed counter
    /// @throws IllegalArgumentException if the name takes more than 65,535 bytes
    /// @throws IllegalStateException while the subsystem is off
    public CpAtomicLong atomicLong(String name) {
        return provider().atomicLong(name);
    }

    /// The semaphore `name`, shared by every member, without permits until [CpSemaphore#init(int)].
    ///
    /// @param name shared name used to obtain this primitive
    /// @return a handle to the named semaphore
    /// @throws IllegalArgumentException if the name takes more than 65,535 bytes
    /// @throws IllegalStateException while the subsystem is off
    public CpSemaphore semaphore(String name) {
        return provider().semaphore(name);
    }

    /// The atomic reference `name`, shared by every member and by HTTP clients, `null` until written. It is
    /// the one of [io.fginc.legio.api.Legio#atomicReference(String, Codec)]; see [LegioReference] for the
    /// comparison, the size and the failures.
    ///
    /// @param <T> type of the value in the application
    /// @param name shared name used to obtain this primitive
    /// @param codec deterministic text form of the values, the same for all the users of the reference
    /// @return a handle to the named consensus-backed reference
    /// @throws IllegalArgumentException if the name takes more than 65,535 bytes
    /// @throws IllegalStateException while the subsystem is off
    public <T> LegioReference<T> atomicReference(String name, Codec<T> codec) {
        return LegioReference.encoded(provider().atomicReference(name), codec);
    }

    /// The latch `name`, shared by every member and by HTTP clients, at zero until its count is set. It is the
    /// one of [io.fginc.legio.api.Legio#countDownLatch(String)]; see [LegioCountDownLatch] for the rounds and
    /// the failures.
    ///
    /// @param name shared name used to obtain this primitive
    /// @return a handle to the named consensus-backed latch
    /// @throws IllegalArgumentException if the name takes more than 65,535 bytes
    /// @throws IllegalStateException while the subsystem is off
    public LegioCountDownLatch countDownLatch(String name) {
        return provider().countDownLatch(name);
    }

    /// The CP map `name`, shared by every member, empty until written; see [CpMap] for its transactions
    /// over several keys. Every CP map lives in the same Raft group, so a transaction may span several of
    /// them.
    ///
    /// @param <K> type of the keys stored in the consensus group
    /// @param <V> type of the stored values
    /// @param name shared name used to obtain this primitive
    /// @return a handle to the named consensus-backed map
    /// @throws IllegalArgumentException if the name takes more than 65,535 bytes
    /// @throws IllegalStateException while the subsystem is off
    public <K, V> CpMap<K, V> map(String name) {
        return provider().map(name);
    }
}
