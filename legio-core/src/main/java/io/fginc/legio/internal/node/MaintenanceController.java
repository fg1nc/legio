package io.fginc.legio.internal.node;

import io.fginc.legio.ClusterState;
import io.fginc.legio.MaintenancePreview;
import io.fginc.legio.MaintenancePreview.Destination;
import io.fginc.legio.MaintenanceStatus;
import io.fginc.legio.MaintenanceStatus.Phase;
import io.fginc.legio.Member;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.SwimMembership;
import io.fginc.legio.internal.cluster.TopologyAttribute;
import io.fginc.legio.internal.net.Ack;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.partition.PartitionTable;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.PrivateFiles;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Only the local operator can change placement. The wire message asks for a read-only vote.
 * Announce intent locally BEFORE contacting every other member, including prospective drainers.
 * Two candidates in the same view cannot both obtain the other's vote. No lock is taken by
 * the receiver, so simultaneous checks never wait for one another.
 */
public final class MaintenanceController {
    private static final System.Logger LOG = System.getLogger(MaintenanceController.class.getName());

    private record Check(String target, String receiver, String roster, boolean draining, long blocks, long nativeBytes)
            implements Message {
        static final MessageType<Check> TYPE = new MessageType<>(
                16,
                Check.class,
                in -> new Check(
                        in.readUTF(), in.readUTF(), in.readUTF(), in.readBoolean(), in.readLong(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(target);
            out.writeUTF(receiver);
            out.writeUTF(roster);
            out.writeBoolean(draining);
            out.writeLong(blocks);
            out.writeLong(nativeBytes);
        }
    }

    private final Node node;
    private final SwimMembership membership;
    private final String self;
    private final Path marker;
    private volatile MaintenanceStatus last;
    private String pinned;
    private volatile boolean stopping;
    private long cycle;

    MaintenanceController(Node node, SwimMembership membership, Path dir) {
        this.node = node;
        this.membership = membership;
        self = node.self().uuid();
        marker = dir == null ? null : dir.resolve("maintenance");
        node.messenger().register(Check.TYPE, this::vote);
    }

    /** Restore before the first sync, even if the previous process crashed mid-transfer. */
    void restore() {
        if (marker != null && !Files.notExists(marker)) {
            membership.maintenanceRequested(true);
            publish(Phase.BLOCKED, "Restarted in maintenance. Resume explicitly.");
        }
    }

    public boolean excluded() {
        return membership.inMaintenance();
    }

    public MaintenanceStatus status() {
        MaintenanceStatus snapshot = last;
        return snapshot == null ? observation(excluded() ? Phase.PREPARING : Phase.ACTIVE, "") : snapshot;
    }

    private void identify(String uuid, long generation) {
        require(!stopping && node.isRunning() && membership.joined(), "Member unavailable");
        require(self.equals(uuid) && generation == membership.generation(self), "Wrong member UUID or generation");
    }

    private void requireDrainable() {
        require(!node.self().lite(), "A lite member holds no data");
        require(marker != null, "Maintenance requires a persistent member identity");
    }

    /** Do not hold the start/stop monitor during a read-only vote. A real request can fence writes immediately. */
    public MaintenancePreview preview(String uuid, long generation) {
        identify(uuid, generation);
        List<Destination> destinations = new ArrayList<>();
        String reason = "";
        try {
            require(!excluded(), "Member already in maintenance");
            requireDrainable();
            verify(roster(), false, destinations);
            require(!excluded(), "Maintenance started during preview");
        } catch (LegioException e) {
            reason = e.getMessage();
        }
        identify(uuid, generation);
        return new MaintenancePreview(uuid, generation, node.clock().millis(), destinations, reason);
    }

    public synchronized MaintenanceStatus start(String uuid, long generation) {
        identify(uuid, generation);
        if (excluded()) return status();
        requireDrainable();
        membership.maintenanceRequested(true);
        try {
            String roster = roster();
            verify(roster, false);
            identify(uuid, generation);
            PrivateFiles.replace(
                    marker.resolveSibling("maintenance.tmp"), marker, (self + "\n").getBytes(StandardCharsets.UTF_8));
            try {
                publish(Phase.DRAINING, "");
            } catch (RuntimeException e) {
                if (!membership.view().maintenance().contains(self)) Files.deleteIfExists(marker);
                throw e;
            }
            pinned = roster;
            cycle++;
            log("started");
            schedule();
            return status();
        } catch (IOException e) {
            throw new LegioException("Could not persist maintenance", e);
        } finally {
            membership.maintenanceRequested(false);
        }
    }

    private void schedule() {
        long current = cycle;
        node.scheduler()
                .schedule(
                        Duration.ofSeconds(2),
                        () -> node.scheduler().execute("maintenance-check", () -> tick(current)));
    }

    private synchronized void tick(long current) {
        if (cycle != current || stopping || pinned == null || !node.isRunning()) return;
        try {
            if (!node.partitions().copies().isEmpty()) {
                require(pinned.equals(roster()), "Data member, topology or generation changed");
                require(node.clusterState() == ClusterState.ACTIVE, "Cluster not ACTIVE");
                publish(Phase.DRAINING, "Transferring copies");
            } else {
                if (last.phase() != Phase.READY) node.confirmPeerCopies();
                verify(pinned, true);
                publish(Phase.READY, "");
            }
        } catch (IOException e) {
            publish(Phase.BLOCKED, "Replicated structures not confirmed");
        } catch (RuntimeException e) {
            publish(Phase.BLOCKED, e instanceof LegioException ? e.getMessage() : "Verification failed");
        } finally {
            if (node.isRunning()) schedule();
        }
    }

    public synchronized void resume(String uuid, long generation) {
        identify(uuid, generation);
        if (!excluded()) return;
        require(node.clusterState() == ClusterState.ACTIVE, "Cluster is not ACTIVE");
        try {
            Files.deleteIfExists(marker);
        } catch (IOException e) {
            throw new LegioException("Could not clear maintenance", e);
        }
        membership.maintenance(null);
        pinned = null;
        last = null;
        membership.maintenanceRequested(false);
        log("resumed");
    }

    public synchronized void stop(String uuid, long generation, Runnable shutdown) {
        identify(uuid, generation);
        require(pinned != null, "Start maintenance before requesting shutdown");
        require(status().phase() == Phase.READY, "Wait for READY before requesting shutdown");
        try {
            require(node.partitions().copies().isEmpty(), "Copies still held");
            node.confirmPeerCopies();
            verify(pinned, true);
            identify(uuid, generation);
        } catch (IOException | LegioException e) {
            publish(Phase.BLOCKED, e.getMessage());
            throw new LegioException("Shutdown refused: " + e.getMessage(), e);
        }
        stopping = true;
        log("shutdown verified");
        shutdown.run();
    }

    private MaintenanceStatus observation(Phase phase, String reason) {
        return new MaintenanceStatus(
                phase,
                node.partitions().copies().size(),
                node.blocks().blockCount(),
                node.blocks().usedBytes(),
                node.clock().millis(),
                reason);
    }

    private void publish(Phase phase, String reason) {
        String detail = reason == null ? "" : reason.substring(0, Math.min(256, reason.length()));
        MaintenanceStatus report = observation(phase, detail);
        membership.maintenance(phase + "|" + report.partitions() + "|" + report.blockBytes() + "|" + report.checkedAt()
                + "|" + report.blocks() + "|" + detail);
        if (last == null || last.phase() != phase) log(phase + " " + detail);
        last = report;
    }

    private void log(String message) {
        LOG.log(
                System.Logger.Level.INFO,
                "Maintenance " + self + " generation " + membership.generation(self) + " " + message);
    }

    /** Pin every data process and placement input. A lite observer may reconnect during a drain. */
    private String roster() {
        StringBuilder text = new StringBuilder()
                .append(node.partitionCount())
                .append('/')
                .append(node.config().backupCount())
                .append('/')
                .append(node.config().cpMemberCount());
        List<MemberRecord> records = membership.records().stream()
                .filter(r -> r.state().counted() && !r.member().lite())
                .sorted(Comparator.comparing(MemberRecord::uuid))
                .toList();
        for (MemberRecord r : records) {
            require(r.state() == MemberState.ALIVE, "Suspect member");
            String id = r.uuid();
            String topology = r.attributes().getOrDefault(TopologyAttribute.KEY, "");
            text.append('/')
                    .append(id.length())
                    .append(':')
                    .append(id)
                    .append('/')
                    .append(r.generation())
                    .append('/')
                    .append(topology.length())
                    .append(':')
                    .append(topology);
        }
        return UUID.nameUUIDFromBytes(text.toString().getBytes(StandardCharsets.UTF_8))
                .toString();
    }

    private void verify(String expected, boolean draining) {
        verify(expected, draining, null);
    }

    private void verify(String expected, boolean draining, List<Destination> preview) {
        var before = membership.view();
        PartitionTable original = node.partitions().table();
        var local = new Check(self, self, expected, draining, 0, 0);
        validate(local);
        Map<String, Destination> incoming = draining
                ? Map.of()
                : node.partitions()
                        .incoming(node.partitions().without(self), EngineBinaryMaps::isBlockMap, preview != null);
        List<CompletableFuture<Message>> pending = new ArrayList<>();
        for (Member peer : before.members()) {
            if (peer.uuid().equals(self)) continue;
            Destination dest = incoming.get(peer.uuid());
            if (preview != null && dest != null) preview.add(dest);
            Check check = new Check(
                    self,
                    peer.uuid(),
                    expected,
                    draining,
                    dest == null ? 0 : dest.blockBytes(),
                    dest == null ? 0 : dest.nativeBytes());
            pending.add(node.messenger()
                    .request(peer.address(), check)
                    .exceptionally(e -> new Failure("No confirmation from " + peer.uuid())));
        }
        try {
            node.scheduler().await(CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LegioException("Verification interrupted", e);
        } catch (ExecutionException e) {
            throw new LegioException("Verification failed", e);
        }
        for (var result : pending) {
            Message answer = result.join();
            require(answer instanceof Ack, answer instanceof Failure f ? f.message() : "Missing confirmation");
        }
        require(before.equals(membership.view()), "Membership changed during verification");
        require(original == node.partitions().table(), "Placement changed during verification");
        validate(local);
    }

    private Message vote(Check check) {
        try {
            validate(check);
            return new Ack();
        } catch (LegioException e) {
            return new Failure(self + ": " + e.getMessage());
        }
    }

    private void validate(Check check) {
        var view = membership.view();
        boolean own = self.equals(check.target());
        require(
                node.isRunning()
                        && membership.joined()
                        && self.equals(check.receiver())
                        && view.contains(check.target()),
                "Member unavailable");
        require(
                (own || !excluded()) && view.maintenance().equals(check.draining() ? Set.of(check.target()) : Set.of()),
                "Another drain or placement not yet confirmed");
        require(
                node.clusterState() == ClusterState.ACTIVE && membership.clusterStateAdopted(),
                "Cluster not converged on ACTIVE");
        require(check.roster().equals(roster()), "Data member, topology or generation changed");
        List<Member> remaining = view.without(check.target()).dataMembers();
        require(remaining.size() > node.config().backupCount(), "Insufficient data members for all copies");
        require(
                node.config().maps().values().stream().allMatch(m -> m.minClusterSize() <= remaining.size()),
                "Map quorum would be lost");
        var partitions = node.partitions();
        PartitionTable table = partitions.table();
        require(!partitions.departing() && table.reserved().isEmpty(), "Departure or baseline reservation in progress");
        var planned = partitions.without(check.target());
        require(!planned.placement().degraded(), "Degraded target topology");
        if (!check.draining() && table.placement().zones() > 1)
            require(planned.placement().zones() > 1, "Would lose zone separation");
        if (!check.draining() && table.placement().racks() > 1)
            require(planned.placement().racks() > 1, "Would lose rack separation");
        if (node.self().lite()) return;
        require(node.missingBlocks() == 0, "File copies missing");
        require(
                check.blocks()
                        <= node.config().fileStorageMaxBytes() - node.blocks().usedBytes(),
                "Insufficient block capacity");
        if (node.offHeap() != null)
            require(
                    check.nativeBytes()
                            <= node.offHeap().maxBytes() - node.offHeap().usedBytes(),
                    "Insufficient native capacity");
        if (node.journal() != null) {
            require(
                    node.journal().failure() == null
                            && partitions.restart().open()
                            && partitions.restart().lost().isEmpty(),
                    "Persistent maps unavailable");
        }
        if (check.draining() && own) {
            require(!node.busy(), "Tasks or coordinators still running");
            require(node.blocks().blockCount() == 0 && node.blocks().usedBytes() == 0, "File blocks still held");
        }
        for (var group : node.cpGroups()) {
            require(
                    group.members().stream().noneMatch(m -> m.uuid().equals(check.target())),
                    "A CP voter cannot drain while it holds a Raft log");
            long voters = group.members().stream().filter(remaining::contains).count();
            require(voters > group.members().size() / 2 && !group.role().equals("FAILED"), "Raft majority unavailable");
            if (!group.role().equals("NONE"))
                require(
                        group.leader() != null
                                && remaining.contains(group.leader())
                                && group.appliedIndex() >= group.commitIndex(),
                        "Raft leader or apply pending");
        }
        var active = new HashSet<Integer>();
        for (var copy : partitions.copies()) {
            require(
                    copy.state() == ReplicaState.ACTIVE && table.isReplica(copy.partition(), self),
                    "Transfers still in progress");
            active.add(copy.partition());
        }
        for (int p = 0; p < table.partitionCount(); p++) {
            require(table.replicas(p).size() == node.config().backupCount() + 1, "Incomplete placement");
            if (check.draining()) require(table.replicas(p).equals(planned.replicas(p)), "Placement not confirmed");
            if (table.isReplica(p, self)) require(active.contains(p), "Active copy missing");
        }
        require(table == partitions.table(), "Placement changed during verification");
    }

    private static void require(boolean ok, String message) {
        if (!ok) throw new LegioException(message);
    }
}
