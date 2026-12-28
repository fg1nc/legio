package io.fginc.legio.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class SqlMapsTest {

    private static final SqlSchema CLIENTS =
            SqlSchema.of(new SqlColumn("id", SqlType.BIGINT), new SqlColumn("limit", SqlType.decimal(12, 2)));

    @Test
    void everyMemberKnowsTheColumnsEvenAfterTheOneThatDeclaredThemLeft() throws Exception {
        String cluster = "sql-maps-" + UUID.randomUUID();
        int[] ports = TestPorts.free(2);
        try (LegioNode a = TestCluster.start(cluster, ports[0])) {
            LegioNode b = TestCluster.start(cluster, ports[1], ports[0]);
            try (b) {
                TestCluster.await("two members", () -> a.members().size() == 2);
                SqlMaps.of(b).declare("clients", CLIENTS);
                assertEquals(Map.of("clients", CLIENTS), SqlMaps.of(a).all());
                assertFalse(a.localMapNames().contains("clients"), "declaring creates no map");
            }
            SqlMaps maps = SqlMaps.of(a);
            assertEquals(Optional.of(CLIENTS), maps.schema("clients"));

            a.<Integer, Row>memberMap("clients").put(1, Row.of(List.of("id", "limit"), 7L, null));
            var rows = LegioSql.on(Datasets.on(a))
                    .withMap("clients", maps.schema("clients").orElseThrow(), "clients")
                    .query("SELECT id FROM clients")
                    .rows()
                    .collect();
            assertEquals(List.of(Row.of(List.of("id"), 7L)), rows);

            SqlSchema less = SqlSchema.of(new SqlColumn("id", SqlType.BIGINT));
            maps.declare("clients", less);
            assertEquals(Optional.of(less), maps.schema("clients"));
            assertTrue(maps.remove("clients"));
            assertFalse(maps.remove("clients"));
            assertEquals(1, a.memberMap("clients").size(), "the entries stay");
            for (String name : List.of(" ", "__legio.files")) {
                assertThrows(IllegalArgumentException.class, () -> maps.declare(name, CLIENTS));
            }
        }
    }
}
