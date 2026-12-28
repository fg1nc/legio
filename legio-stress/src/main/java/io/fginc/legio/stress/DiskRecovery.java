package io.fginc.legio.stress;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Repair of the VM whose journals refused writes. Ordinary rolling restarts still require SAFE. */
final class DiskRecovery {
    private DiskRecovery() {}

    @FunctionalInterface
    interface Metrics {
        Api.Reply read(Node node) throws InterruptedException;
    }

    @FunctionalInterface
    interface Restart {
        void run(Node node) throws Exception;
    }

    /**
     * A failed journal cannot count towards SAFE until restarted. Allow missing copies only on
     * the affected VM's servers still awaiting repair. Before proceeding to the next server, the
     * previous one must be back and reporting all its copies. The bench checks global SAFE last.
     */
    static void repair(List<Node> nodes, int machine, Duration timeout, Metrics metrics, Restart restart)
            throws Exception {
        var victims = nodes.stream().filter(n -> n.machine() == machine).toList();
        if (victims.isEmpty()) throw new IllegalStateException("No servers on vm" + machine);
        Set<Node> pending = new HashSet<>(victims);
        for (Node victim : victims) {
            long start = System.nanoTime();
            while (true) {
                Node blocked = null;
                for (Node node : nodes) {
                    if (!ready(metrics.read(node), nodes.size(), pending.contains(node))) {
                        blocked = node;
                        break;
                    }
                }
                if (blocked == null) break;
                if (System.nanoTime() - start >= timeout.toNanos())
                    throw new IllegalStateException(blocked.name() + " not ready to repair " + victim.name());
                Thread.sleep(1000);
            }
            restart.run(victim);
            pending.remove(victim);
        }
    }

    /** Local views identify which server lacks copies. Unknown or absent metrics cannot authorize a stop. */
    private static boolean ready(Api.Reply reply, int members, boolean pending) {
        if (reply.status() != 200) return false;
        var lines =
                reply.body().lines().filter(line -> line.startsWith("legio_")).collect(Collectors.toSet());
        return lines.contains("legio_ready 1")
                && lines.contains("legio_members_alive " + members)
                && lines.contains("legio_members_suspect 0")
                && lines.contains("legio_placement_topology_aware 1")
                && lines.contains("legio_placement_degraded_partitions 0")
                && lines.contains("legio_persistence_phase 3")
                && lines.contains("legio_persistence_lost_partitions 0")
                && (pending
                        || lines.contains("legio_partitions_at_risk 0")
                                && lines.contains("legio_file_blocks_at_risk 0"));
    }
}
