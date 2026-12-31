package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TestPorts;
import java.util.UUID;
import org.apache.calcite.avatica.Meta.StatementType;
import org.apache.calcite.avatica.remote.AvaticaRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(90)
@SuppressWarnings("try")
class TableAccessTest {
    @Test
    void twoGatewaysExcludeSchemaChangesDuringKeyMutations() throws Exception {
        var ports = TestPorts.free(2);
        String cluster = "access-" + UUID.randomUUID();
        try (var a = JdbcDemo.member(cluster, ports[0]);
                var b = JdbcDemo.member(cluster, ports[1], "127.0.0.1:" + ports[0])) {
            JdbcDemo.populate(a, b);
            try (var first = TableAccess.enter(a, "t", StatementType.INSERT);
                    var second = TableAccess.enter(b, "t", StatementType.DELETE);
                    var other = TableAccess.enter(b, "other", StatementType.ALTER)) {
                assertEquals(
                        "40001",
                        assertThrows(AvaticaRuntimeException.class, () -> TableAccess.enter(a, "t", StatementType.DROP))
                                .getSqlState());
            }
            try (var exclusive = TableAccess.enter(a, "t", StatementType.ALTER)) {
                assertThrows(AvaticaRuntimeException.class, () -> TableAccess.enter(b, "t", StatementType.UPDATE));
                assertThrows(AvaticaRuntimeException.class, () -> TableAccess.enter(b, "t", StatementType.ALTER));
            }
            try (var write = TableAccess.enter(b, "t", StatementType.UPDATE)) {
                assertTrue(a.isReady());
            }
        }
    }
}
