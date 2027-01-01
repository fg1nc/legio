package io.fginc.legio.metrics;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.metrics.internal.JvmReading;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.function.Supplier;
import javax.management.JMException;
import javax.management.ObjectName;
import javax.management.StandardMBean;

/**
 * Local gauges and counters for one member. Each scrape or JMX read stays local:
 * no calls to other members, no keys, map names or unbounded labels.
 */
public final class NodeMetrics {
    private final LegioNode node;
    private final Supplier<JvmReading> jvm;

    private static final List<MeasureSource> SOURCES =
            ServiceLoader.load(MeasureSource.class, NodeMetrics.class.getClassLoader()).stream()
                    .map(ServiceLoader.Provider::get)
                    .toList();

    /// Reads this node until it shuts down.
    ///
    /// @param node member whose local measurements should be exposed
    public NodeMetrics(LegioNode node) {
        this(node, JvmReading::now);
    }

    /// With another source than this process for the `jvm_` series.
    NodeMetrics(LegioNode node, Supplier<JvmReading> jvm) {
        this.node = Objects.requireNonNull(node);
        this.jvm = jvm;
    }

    /** One JMX attribute, mapped to CompositeData by the platform. */
    public interface ViewMXBean {
        /// Returns a snapshot of local node measurements for a JMX reader.
        ///
        /// @return the measurements exposed through the management bean
        Snapshot getSnapshot();
    }

    /**
     * Readiness, local view of the cluster, then partitions and storage held by this member, then
     * the split-brain protection: map settings given a minimum cluster size, and those of them whose
     * minimum this member does not see (their protected operations are refused here), then the
     * placement over the topology ({@link io.fginc.legio.PlacementInfo}): 1 when placement follows the
     * topology, partitions with two copies on one host, rack or zone, data members without topology
     * while others declare one, and the distinct zones and hosts. Last, the persistent maps ({@link
     * io.fginc.legio.PersistenceInfo}): the restart phase (0 none, 1 recovering, 2 waiting, 3 serving),
     * the lost partitions, then this member's journal, all 0 without one: journal and snapshot
     * bytes, syncs, their total and longest time in microseconds, snapshots written, when the last
     * one was (milliseconds since the epoch, 0 for none), and how long reading the journal took at
     * start, in milliseconds. Last, the native memory of the off-heap maps ({@link
     * io.fginc.legio.MemberInfo.OffHeap}), all 0 when this member keeps none: bytes used by the entries,
     * bytes held, and the limit (0 for none). Then how long an expired entry may wait for the background
     * purge, in milliseconds ({@link LegioNode#expiryLag}), and the duration of a
     * round of the comparison of copies, in microseconds ({@link LegioNode#antiEntropyRound}).
     */
    public record Snapshot(
            boolean ready,
            long aliveMembers,
            long suspectMembers,
            long partitionsAtRisk,
            long blocksAtRisk,
            long migrations,
            long primaryPartitions,
            long backupPartitions,
            long entries,
            long bytes,
            long backupEntries,
            long backupBytes,
            long blocks,
            long blockBytes,
            long quorumProtected,
            long quorumMissing,
            boolean topologyAware,
            long degradedPartitions,
            long undeclaredMembers,
            long zones,
            long hosts,
            long persistencePhase,
            long lostPartitions,
            boolean journal,
            long journalLogBytes,
            long journalSnapshotBytes,
            long journalSyncs,
            long journalSyncMicros,
            long journalMaxSyncMicros,
            long journalSnapshots,
            long journalLastSnapshotMillis,
            long journalRecoveryMillis,
            boolean offHeap,
            long offHeapUsedBytes,
            long offHeapReservedBytes,
            long offHeapMaxBytes,
            long expiryLagMillis,
            long antiEntropyRoundMicros) {}

    /// Only the local member's storage is counted, never remote copies.
    ///
    /// @return local measurements at the time of the request
    public Snapshot snapshot() {
        var info = node.info();
        var self = info.members().stream().filter(MemberInfo::local).findFirst().orElseThrow();
        var storage = self.storage().orElse(MemberInfo.Storage.EMPTY);
        var persistence = node.persistence();
        var journal = persistence.journal();
        var offHeap = storage.offHeap();
        return new Snapshot(
                node.isReady(),
                info.members().stream()
                        .filter(m -> m.state() == MemberInfo.State.ALIVE)
                        .count(),
                info.members().stream()
                        .filter(m -> m.state() == MemberInfo.State.SUSPECT)
                        .count(),
                info.partitionsAtRisk(),
                info.blocksAtRisk(),
                info.migrations().size(),
                self.primaries(),
                self.backups(),
                storage.entries(),
                storage.bytes(),
                storage.backupEntries(),
                storage.backupBytes(),
                storage.blocks(),
                storage.blockBytes(),
                info.quorums().size(),
                info.quorums().stream().filter(q -> !q.present()).count(),
                info.placement().topologyAware(),
                info.placement().degradedPartitions(),
                info.placement().undeclared().size(),
                info.placement().zones(),
                info.placement().hosts(),
                persistence.phase().ordinal(),
                persistence.lostPartitions().size(),
                journal != null,
                journal == null ? 0 : journal.logBytes(),
                journal == null ? 0 : journal.snapshotBytes(),
                journal == null ? 0 : journal.syncs(),
                journal == null ? 0 : journal.syncTime().toNanos() / 1000,
                journal == null ? 0 : journal.maxSync().toNanos() / 1000,
                journal == null ? 0 : journal.snapshots(),
                journal == null || journal.lastSnapshot() == null
                        ? 0
                        : journal.lastSnapshot().toEpochMilli(),
                journal == null ? 0 : journal.recovery().toMillis(),
                offHeap.present(),
                offHeap.usedBytes(),
                offHeap.reservedBytes(),
                offHeap.maxBytes() == Long.MAX_VALUE ? 0 : offHeap.maxBytes(),
                node.expiryLag().toMillis(),
                node.antiEntropyRound().toNanos() / 1000);
    }

    /// Registers on the JVM's platform MBean server. Close the handle before stopping the node.
    ///
    /// @return a handle for unregistering the management bean
    /// @throws JMException if the metrics bean cannot be registered
    public Registration register() throws JMException {
        var name = new ObjectName("io.fginc.legio:type=Node,id="
                + ObjectName.quote(node.localMember().uuid()));
        var bean = new StandardMBean(this::snapshot, ViewMXBean.class, true);
        ManagementFactory.getPlatformMBeanServer().registerMBean(bean, name);
        return new Registration(name);
    }

    /** Ownership of one registration. Close is idempotent. */
    public static final class Registration implements AutoCloseable {
        private final ObjectName name;
        private boolean closed;

        private Registration(ObjectName name) {
            this.name = name;
        }

        /// {@return the JMX object name under which this member's metrics are registered}
        public ObjectName name() {
            return name;
        }

        @Override
        public synchronized void close() throws JMException {
            if (!closed) {
                ManagementFactory.getPlatformMBeanServer().unregisterMBean(name);
                closed = true;
            }
        }
    }

    /// Prometheus text format 0.0.4, including the final newline.
    ///
    /// @return the locally measured series in Prometheus text format
    public String prometheus() {
        var out = new StringBuilder();
        for (Measure measure : measures()) {
            String name = "legio_" + measure.name();
            out.append("# HELP ")
                    .append(name)
                    .append(' ')
                    .append(measure.help())
                    .append('\n');
            out.append("# TYPE ").append(name).append(measure.counter() ? " counter\n" : " gauge\n");
            out.append(name).append(' ').append(measure.value()).append('\n');
        }
        return out.toString();
    }

    /**
     * One value read on this member.
     *
     * @param name its Prometheus name without the {@code legio_} prefix, such as {@code primary_bytes};
     *     a counter ends with {@code _total}
     * @param help what it measures, in one sentence
     * @param counter whether it only grows until the member restarts, or the JVM for the {@code jvm_}
     *     series; otherwise a gauge
     * @param value a {@link Long} or a {@link Double}
     */
    public record Measure(String name, String help, boolean counter, Number value) {}

    /// The series of [#prometheus()], for another way to send them. What does not apply to this member,
    /// such as the journal without persistent maps, is absent. So is what the JVM cannot measure.
    ///
    /// The `jvm_` series describe the whole Java process: members sharing a JVM all report the same
    /// resources, which must not be added up. Each call reads them again, apart from
    /// [LegioNode#jvmInfo], whose cache and CPU percentage it leaves alone.
    ///
    /// @return the local measurements, read once
    public List<Measure> measures() {
        var s = snapshot();
        List<Measure> out = new ArrayList<>();
        gauge(out, "ready", "Ready to serve requests.", s.ready() ? 1 : 0);
        gauge(out, "members_alive", "Alive members in the local view.", s.aliveMembers());
        gauge(out, "members_suspect", "Suspected members in the local view.", s.suspectMembers());
        gauge(out, "partitions_at_risk", "Partitions missing copies in the local view.", s.partitionsAtRisk());
        gauge(
                out,
                "file_blocks_at_risk",
                "File blocks without all their copies, in the partitions this member is primary for.",
                s.blocksAtRisk());
        gauge(out, "migrations", "Migrations visible locally.", s.migrations());
        gauge(out, "primary_partitions", "Primary partitions on this member.", s.primaryPartitions());
        gauge(out, "backup_partitions", "Backup partitions on this member.", s.backupPartitions());
        gauge(out, "primary_entries", "Primary entries on this member.", s.entries());
        gauge(out, "primary_bytes", "Primary storage on this member in bytes.", s.bytes());
        gauge(out, "backup_entries", "Backup entries on this member.", s.backupEntries());
        gauge(out, "backup_bytes", "Backup storage on this member in bytes.", s.backupBytes());
        gauge(
                out,
                "expiry_lag_seconds",
                "Longest time an expired entry may now wait for the background purge on this member.",
                s.expiryLagMillis() / 1e3);
        gauge(
                out,
                "anti_entropy_round_seconds",
                "Duration of the last comparison of the copies with the backups on this member.",
                s.antiEntropyRoundMicros() / 1e6);
        gauge(out, "file_blocks", "File blocks kept by this member, primary and backup copies.", s.blocks());
        gauge(out, "file_block_bytes", "Size of the file blocks kept by this member in bytes.", s.blockBytes());
        gauge(out, "quorum_protected", "Map settings with a minimum cluster size.", s.quorumProtected());
        gauge(
                out,
                "quorum_missing",
                "Map settings whose minimum cluster size this member does not see: their operations are refused.",
                s.quorumMissing());
        gauge(
                out,
                "placement_topology_aware",
                "1 when partition copies follow the topology.",
                s.topologyAware() ? 1 : 0);
        gauge(
                out,
                "placement_degraded_partitions",
                "Partitions with two copies on one host, rack or zone.",
                s.degradedPartitions());
        gauge(
                out,
                "placement_undeclared_members",
                "Data members without topology while others declare one.",
                s.undeclaredMembers());
        gauge(out, "topology_zones", "Distinct zones of the data members.", s.zones());
        gauge(out, "topology_hosts", "Distinct hosts of the data members that declare a topology.", s.hosts());
        gauge(
                out,
                "persistence_phase",
                "Restart of the persistent maps: 0 none kept here, 1 recovering, 2 waiting, 3 serving.",
                s.persistencePhase());
        gauge(
                out,
                "persistence_lost_partitions",
                "Partitions of the persistent maps whose copies did not come back after a restart.",
                s.lostPartitions());
        if (s.journal()) {
            gauge(out, "persistence_log_bytes", "Journal bytes not yet folded into a snapshot.", s.journalLogBytes());
            gauge(
                    out,
                    "persistence_snapshot_bytes",
                    "Bytes of the snapshots of the persistent maps.",
                    s.journalSnapshotBytes());
            counter(out, "persistence_syncs_total", "Syncs of the journals to the disk.", s.journalSyncs());
            counter(
                    out,
                    "persistence_sync_seconds_total",
                    "Time spent syncing the journals to the disk.",
                    s.journalSyncMicros() / 1e6);
            gauge(
                    out,
                    "persistence_sync_max_seconds",
                    "Longest sync of the journals since start.",
                    s.journalMaxSyncMicros() / 1e6);
            counter(
                    out,
                    "persistence_snapshots_total",
                    "Snapshots of the persistent maps written.",
                    s.journalSnapshots());
            gauge(
                    out,
                    "persistence_last_snapshot_timestamp_seconds",
                    "When the last snapshot was written; 0 when none was.",
                    s.journalLastSnapshotMillis() / 1e3);
            gauge(
                    out,
                    "persistence_recovery_seconds",
                    "Time reading the persistent maps from the disk took at start.",
                    s.journalRecoveryMillis() / 1e3);
        }
        if (s.offHeap()) {
            gauge(
                    out,
                    "offheap_used_bytes",
                    "Native memory the entries of the off-heap maps take on this member.",
                    s.offHeapUsedBytes());
            gauge(
                    out,
                    "offheap_reserved_bytes",
                    "Native memory held for the off-heap maps on this member, used or not.",
                    s.offHeapReservedBytes());
            if (s.offHeapMaxBytes() > 0) {
                gauge(
                        out,
                        "offheap_max_bytes",
                        "Limit of the native memory of the off-heap maps on this member.",
                        s.offHeapMaxBytes());
            }
        }
        node.tcpStats().ifPresent(tcp -> {
            gauge(out, "tcp_queued_bytes", "Frame bytes waiting for a TCP sender.", tcp.queuedBytes());
            counter(
                    out,
                    "tcp_stalled_write_closures_total",
                    "TCP connections closed for a stalled write.",
                    tcp.stalledWriteClosures());
            counter(
                    out,
                    "tcp_reconnects_total",
                    "Successful outbound TCP reconnections to recent peers.",
                    tcp.reconnects());
            counter(out, "tcp_responses_total", "Outgoing TCP requests that received a response.", tcp.responses());
            counter(
                    out,
                    "tcp_request_seconds_total",
                    "Round-trip time of answered TCP requests, excluding connection setup.",
                    tcp.requestNanos() / 1e9);
        });
        node.tlsStatus().ifPresent(tls -> {
            gauge(
                    out,
                    "tls_certificate_expiry_timestamp_seconds",
                    "When the first TLS certificate presented by this member expires.",
                    tls.expires().getEpochSecond());
            counter(out, "tls_reloads_total", "TLS materials replaced since start.", tls.reloads());
            counter(out, "tls_reload_failures_total", "TLS replacements refused since start.", tls.failures());
            gauge(
                    out,
                    "tls_reload_failing",
                    "1 while the TLS stores in place are refused and the previous ones stay in use.",
                    tls.failure() == null ? 0 : 1);
        });
        jvm(out, jvm.get());
        for (var source : SOURCES) out.addAll(source.measures(node));
        return out;
    }

    private static void jvm(List<Measure> out, JvmReading jvm) {
        if (jvm.heapUsed() >= 0) {
            gauge(out, "jvm_heap_used_bytes", "Java heap used by this process.", jvm.heapUsed());
        }
        if (jvm.heapMax() >= 0 && jvm.heapMax() < Long.MAX_VALUE) {
            gauge(out, "jvm_heap_max_bytes", "Largest size the Java heap of this process can take.", jvm.heapMax());
        }
        if (jvm.directBytes() >= 0) {
            gauge(
                    out,
                    "jvm_direct_buffer_bytes",
                    "Native memory of the direct NIO buffers of this process.",
                    jvm.directBytes());
        }
        if (jvm.threads() >= 0) {
            gauge(
                    out,
                    "jvm_platform_threads",
                    "Live platform threads of this process, without the virtual ones.",
                    jvm.threads());
        }
        if (jvm.uptimeMs() >= 0) {
            gauge(out, "jvm_uptime_seconds", "Time since this JVM started.", jvm.uptimeMs() / 1e3);
        }
        if (jvm.collections() >= 0) {
            counter(
                    out,
                    "jvm_gc_cycles_total",
                    "Garbage collections since this JVM started, all collectors together.",
                    jvm.collections());
        }
        if (jvm.collectionMs() >= 0) {
            counter(
                    out,
                    "jvm_gc_seconds_total",
                    "Time the garbage collections took since this JVM started, all collectors together.",
                    jvm.collectionMs() / 1e3);
        }
        if (jvm.processors() >= 0) {
            gauge(out, "jvm_available_processors", "Processors available to this JVM.", jvm.processors());
        }
        if (jvm.cpuNanos() >= 0) {
            counter(
                    out,
                    "jvm_cpu_seconds_total",
                    "CPU time this process used since it started, on all processors together.",
                    jvm.cpuNanos() / 1e9);
        }
    }

    private static void counter(List<Measure> out, String name, String help, long value) {
        out.add(new Measure(name, help, true, value));
    }

    private static void counter(List<Measure> out, String name, String help, double value) {
        out.add(new Measure(name, help, true, value));
    }

    private static void gauge(List<Measure> out, String name, String help, long value) {
        out.add(new Measure(name, help, false, value));
    }

    private static void gauge(List<Measure> out, String name, String help, double value) {
        out.add(new Measure(name, help, false, value));
    }
}
