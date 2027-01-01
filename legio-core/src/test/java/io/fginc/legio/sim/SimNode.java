package io.fginc.legio.sim;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.node.Node;
import io.fginc.legio.stream.api.Streams;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * A node of a {@link Simulation}. Call it from the test thread only: a call that waits (a map
 * operation, a graceful shutdown) runs the simulation until it returns.
 */
public final class SimNode {

    private final String host;
    private final Node node;
    private final LegioNode legio;
    private final SimScheduler.Group group;

    SimNode(String host, Node node, LegioNode legio, SimScheduler.Group group) {
        this.host = host;
        this.node = node;
        this.legio = legio;
        this.group = group;
    }

    /** The host name it listens on, as the network's fault methods take it. */
    public String host() {
        return host;
    }

    LegioNode memberApi() {
        return legio;
    }

    public Member member() {
        return legio.localMember();
    }

    public <K, V> LegioMap<K, V> map(String name) {
        return legio.memberMap(name);
    }

    public <K, V> io.fginc.legio.ReplicatedMap<K, V> replicatedMap(String name) {
        return legio.memberReplicatedMap(name);
    }

    public io.fginc.legio.CrdtCounter counter(String name) {
        return legio.counter(name);
    }

    public <E> java.util.Set<E> crdtSet(String name) {
        return legio.memberSet(name);
    }

    /** Its cluster executor; a task's future completes while the simulation runs. */
    public ClusterExecutor executor() {
        return legio.executor();
    }

    /** Its named jobs; they run while the simulation runs. */
    public io.fginc.legio.ClusterJobs jobs() {
        return legio.jobs();
    }

    /** Records that this machine runs {@code job}, which it does not; false when the job changed meanwhile. */
    public boolean claimIdly(String job) {
        return io.fginc.legio.LegioAccess.claimIdly(legio, job);
    }

    /** The attempt this machine is working on for {@code job}, as {@code attempt@member}; null when there is none. */
    public String attemptInProgress(String job) {
        return io.fginc.legio.LegioAccess.attemptInProgress(legio, job);
    }

    /** Makes this machine forget the job it runs, its claim still recorded. */
    public void forget(String job) {
        io.fginc.legio.LegioAccess.forget(legio, job);
    }

    /** Runs {@code step} here before each publication of a detached job's result. */
    public void beforePublishing(Runnable step) {
        io.fginc.legio.LegioAccess.beforePublishing(legio, step);
    }

    /** Its datasets; an action's future completes while the simulation runs. */
    public io.fginc.legio.dataset.api.Datasets datasets() {
        return Datasets.on(legio);
    }

    /** Its streams; a job runs while the simulation runs. */
    public io.fginc.legio.stream.api.Streams streams() {
        return Streams.on(legio);
    }

    /** Its deployed applications. */
    public io.fginc.legio.Applications applications() {
        return legio.applications();
    }

    public LegioFiles files(String name) {
        return LegioFiles.on(legio, name);
    }

    java.nio.file.FileSystem fileSystem() {
        return LegioFiles.fileSystem(legio);
    }

    void detachFileSystem() {
        // This fixture also runs on the off-heap-only classpath.
        if (node.config().services().stream()
                .noneMatch(service -> service.name().equals("files"))) return;
        try {
            LegioFiles.fileSystem(legio).close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Members as this node sees them. */
    public List<Member> members() {
        return legio.members();
    }

    /** The local view of the cluster: no network. */
    public ClusterInfo info() {
        return legio.info();
    }

    /** The cluster with every member's storage; wait for it with {@link Simulation#result}. */
    public CompletableFuture<ClusterInfo> clusterInfo() {
        return legio.clusterInfo();
    }

    /** Where it is in the restart of its persistent maps. */
    public io.fginc.legio.PersistenceInfo persistence() {
        return legio.persistence();
    }

    /** Accepts the loss of the lost partitions of the persistent maps. */
    public void acceptDataLoss() {
        legio.acceptDataLoss();
    }

    public boolean isReady() {
        return legio.isReady();
    }

    /** The node itself, to observe its layers (partition states, epochs). */
    Node node() {
        return node;
    }

    /** Its membership, to observe the protocol: records, events. */
    public Membership membership() {
        return node.membership();
    }

    /**
     * Runs {@code task} as a client of this node, inside its process: it interleaves with every other
     * task, and dies where it stands when the node crashes.
     */
    public void run(String name, Runnable task) {
        group.execute(name, task);
    }

    /** Lets {@code duration} of virtual time go by in the calling task of this node. */
    public void sleep(Duration duration) {
        group.sleep(duration);
    }

    /** Stops at once, as a killed process: no hand-over, no goodbye, none of its tasks runs again. */
    public void crash() {
        node.crash();
    }

    /** Whether it crashed or left: its store may be closed. */
    boolean stopped() {
        return group.isClosed();
    }

    /** Hands its data over and leaves, then stops. */
    public void shutdown() {
        legio.shutdown();
    }

    /**
     * Freezes the node as a long garbage collection would: its timers, tasks and incoming messages
     * wait until {@link #resume()}. Its clock keeps going. Calls the test makes on it still run.
     */
    public void pause() {
        group.pause();
    }

    public void resume() {
        group.resume();
    }

    @Override
    public String toString() {
        return host;
    }

    // --- CP subsystem ---

    /** Its CP subsystem, as on {@link LegioNode#cp()}; an operation's future completes while the simulation runs. */
    public io.fginc.legio.CpSubsystem cp() {
        return legio.cp();
    }

    /** Its Raft groups: a test registers a group of its own on every node, right after start. */
    public io.fginc.legio.raft.RaftService raftGroups() {
        return (io.fginc.legio.raft.RaftService) node.raftGroups();
    }

    // --- stream io ---

    /** Its reliable topic {@code name}, as on {@link LegioNode#topic}. */
    public <E> io.fginc.legio.ReliableTopic<E> topic(String name, int capacity) {
        return legio.memberTopic(name, capacity);
    }
}
