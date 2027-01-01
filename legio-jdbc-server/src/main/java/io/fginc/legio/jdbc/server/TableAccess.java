package io.fginc.legio.jdbc.server;

import static io.fginc.legio.jdbc.server.ReadMeta.error;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentMap;
import org.apache.calcite.avatica.Meta.StatementType;

/**
 * Coordinates JDBC gateways in a healthy cluster. Key mutations may overlap one another,
 * but cannot pass a concurrent DDL between checking the table identity and writing the row.
 * This is a regular replicated map, not a consensus lock across a network partition.
 */
final class TableAccess implements AutoCloseable {
    static final String ACTIVE = LegioConfig.RESERVED_MAP_PREFIX + ".sql.active";
    private static final int MAX_ATTEMPTS = 128;
    /** How long a statement waits for its permit to be released: several lost answers, or a pause of the member. */
    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private static final Duration RETRY_DELAY = Duration.ofMillis(50);

    record Permit(String member, long generation, UUID id, boolean exclusive) implements Serializable {
        boolean current(Map<String, Long> members) {
            return Long.valueOf(generation).equals(members.get(member));
        }
    }

    private final LegioNode node;
    private final ConcurrentMap<String, List<Permit>> active;
    private final String table;
    private final Permit permit;
    private final Duration patience;

    private TableAccess(
            LegioNode node,
            ConcurrentMap<String, List<Permit>> active,
            String table,
            Permit permit,
            Duration patience) {
        this.node = node;
        this.active = active;
        this.table = table;
        this.permit = permit;
        this.patience = patience;
    }

    static TableAccess enter(LegioNode node, String table, StatementType kind) {
        return enter(node, node.memberMap(ACTIVE), table, kind, PATIENCE);
    }

    /** {@code active} is the map {@link #ACTIVE} of {@code node}. */
    static TableAccess enter(
            LegioNode node,
            ConcurrentMap<String, List<Permit>> active,
            String table,
            StatementType kind,
            Duration patience) {
        boolean exclusive = switch (kind) {
            case INSERT, UPDATE, DELETE, UPSERT -> false;
            default -> true;
        };
        String owner = node.localMember().uuid();
        Long generation = node.memberGenerations().get(owner);
        if (generation == null) throw error("08003", "The JDBC gateway has left the cluster");
        var permit = new Permit(owner, generation, UUID.randomUUID(), exclusive);
        var access = new TableAccess(node, active, table, permit, patience);
        try {
            access.acquire();
            return access;
        } catch (UnknownOutcomeException uncertain) {
            // The permit may have been recorded even if the primary lost its reply.
            // Releasing this unique token cannot release another writer's permit.
            try {
                access.close();
            } catch (RuntimeException lost) {
                uncertain.addSuppressed(lost);
            }
            throw uncertain;
        }
    }

    private void acquire() {
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            var previous = active.putIfAbsent(table, List.of(permit));
            if (previous == null) return;
            // Do not steal a slow gateway's permit based on a timeout. Membership includes suspects.
            var members = node.memberGenerations();
            var next = new ArrayList<Permit>();
            for (var existing : previous) {
                if (!existing.current(members)) continue;
                if (permit.exclusive() || existing.exclusive()) throw error("40001", "Concurrent JDBC schema change");
                next.add(existing);
            }
            next.add(permit);
            if (active.replace(table, previous, List.copyOf(next))) return;
        }
        throw error("40001", "Concurrent JDBC table access");
    }

    /** @throws org.apache.calcite.avatica.remote.AvaticaRuntimeException 40003 when the permit may still be held */
    @Override
    public void close() {
        if (release(patience)) return;
        // A permit left behind would block the table for as long as this gateway stays in the cluster.
        Thread.ofVirtual().name("legio-jdbc-release-" + table).start(() -> release(null));
        throw error("40003", "Unknown write outcome after losing access to the table. Check before retrying");
    }

    /**
     * Tries again after a lost answer or a refusal: the token is unique, so a removal repeated after
     * it applied changes nothing. At least twice, for {@code limit}, or for as long as this member is in
     * the cluster when it is null. Returns false when the permit may still be held.
     */
    private boolean release(Duration limit) {
        long start = System.nanoTime();
        for (int tries = 1; ; tries++) {
            try {
                if (removed()) return true;
            } catch (LegioException uncertain) {
                // the next try reads the permits again
            }
            if (!node.isReady()) return false;
            if (limit != null && tries > 1 && System.nanoTime() - start > limit.toNanos()) return false;
            try {
                Thread.sleep(RETRY_DELAY);
            } catch (InterruptedException stop) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    /** One try. False when another gateway changed the permits of the table meanwhile. */
    private boolean removed() {
        // Fast path for a sole writer. Compare-and-remove is atomic on the primary.
        if (active.remove(table, List.of(permit))) return true;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            var previous = active.get(table);
            if (previous == null || !previous.contains(permit)) return true;
            if (previous.size() == 1) {
                if (active.remove(table, previous)) return true;
            } else {
                var remaining = new ArrayList<>(previous);
                remaining.remove(permit);
                if (active.replace(table, previous, List.copyOf(remaining))) return true;
            }
        }
        return false;
    }
}
