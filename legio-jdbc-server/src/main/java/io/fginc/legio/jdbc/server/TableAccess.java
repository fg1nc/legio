package io.fginc.legio.jdbc.server;

import static io.fginc.legio.jdbc.server.ReadMeta.error;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.calcite.avatica.Meta.StatementType;

/**
 * Coordinates JDBC gateways in a healthy cluster. Key mutations may overlap one another,
 * but cannot pass a concurrent DDL between checking the table identity and writing the row.
 * This is a regular replicated map, not a consensus lock across a network partition.
 */
final class TableAccess implements AutoCloseable {
    private static final String ACTIVE = LegioConfig.RESERVED_MAP_PREFIX + ".sql.active";
    private static final int MAX_ATTEMPTS = 128;

    private record Permit(String member, long generation, UUID id, boolean exclusive) implements Serializable {
        boolean current(Map<String, Long> members) {
            return Long.valueOf(generation).equals(members.get(member));
        }
    }

    private final LegioMap<String, List<Permit>> active;
    private final String table;
    private final Permit permit;

    private TableAccess(LegioNode node, String table, Permit permit) {
        this.active = node.memberMap(ACTIVE);
        this.table = table;
        this.permit = permit;
    }

    static TableAccess enter(LegioNode node, String table, StatementType kind) {
        boolean exclusive = switch (kind) {
            case INSERT, UPDATE, DELETE, UPSERT -> false;
            default -> true;
        };
        String owner = node.localMember().uuid();
        Long generation = node.memberGenerations().get(owner);
        if (generation == null) throw error("08003", "The JDBC gateway has left the cluster");
        var permit = new Permit(owner, generation, UUID.randomUUID(), exclusive);
        var access = new TableAccess(node, table, permit);
        try {
            access.acquire(node);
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

    private void acquire(LegioNode node) {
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

    @Override
    public void close() {
        try {
            // Fast path for a sole writer. Compare-and-remove is atomic on the primary.
            if (active.remove(table, List.of(permit))) return;
            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
                var previous = active.get(table);
                if (previous == null || !previous.contains(permit)) return;
                if (previous.size() == 1) {
                    if (active.remove(table, previous)) return;
                } else {
                    var remaining = new ArrayList<>(previous);
                    remaining.remove(permit);
                    if (active.replace(table, previous, List.copyOf(remaining))) return;
                }
            }
        } catch (LegioException failure) {
            throw error("40003", "Unknown write outcome after losing access to the table. Check before retrying");
        }
        throw error("40003", "Unable to release JDBC table access. Check before retrying");
    }
}
