package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.UnknownOutcomeException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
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

    @Test
    void aPermitWhoseAnswerWasLostIsNeverLeftBehind() throws Exception {
        try (var gateway = JdbcDemo.member("lost-" + UUID.randomUUID(), TestPorts.free(1)[0])) {
            await(gateway::isReady);
            for (boolean applied : new boolean[] {true, false}) {
                for (boolean shared : new boolean[] {true, false}) {
                    String scenario = "applied: " + applied + ", shared: " + shared;
                    var permits = new LossyPermits(gateway);
                    // Another statement on the table keeps its own permit throughout.
                    var other = shared ? TableAccess.enter(gateway, "t", StatementType.INSERT) : null;
                    int others = permits.held("t");

                    permits.lose("taking", 1, applied);
                    assertThrows(UnknownOutcomeException.class, () -> permits.enter("t"), scenario);
                    assertEquals(others, permits.held("t"), "taken, " + scenario);

                    var access = permits.enter("t");
                    permits.lose("releasing", 1, applied);
                    access.close();
                    assertEquals(others, permits.held("t"), "released, " + scenario);

                    permits.lose("taking", 1, applied);
                    permits.lose("releasing", 1, applied);
                    assertThrows(UnknownOutcomeException.class, () -> permits.enter("t"), scenario);
                    assertEquals(others, permits.held("t"), "taken then released, " + scenario);

                    if (shared) other.close();
                    TableAccess.enter(gateway, "t", StatementType.ALTER).close();
                }
            }
        }
    }

    @Test
    void aPermitThatCannotBeReleasedInTimeIsReleasedOnceTheMembersAnswer() throws Exception {
        try (var gateway = JdbcDemo.member("late-" + UUID.randomUUID(), TestPorts.free(1)[0])) {
            await(gateway::isReady);
            var permits = new LossyPermits(gateway);
            var access = permits.enter("t");
            permits.lose("releasing", Integer.MAX_VALUE, false);
            assertEquals(
                    "40003",
                    assertThrows(AvaticaRuntimeException.class, access::close).getSqlState());
            assertEquals(1, permits.held("t"));

            permits.lose("releasing", 0, false);
            await(() -> permits.held("t") == 0);
            TableAccess.enter(gateway, "t", StatementType.DROP).close();
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        while (!condition.getAsBoolean()) Thread.sleep(10); // until the time limit of the class
    }

    /** The permits of a gateway, seen through a network that loses the answer of some writes. */
    private static final class LossyPermits {
        private final LegioNode gateway;
        private final ConcurrentMap<String, List<TableAccess.Permit>> real;
        private final ConcurrentMap<String, List<TableAccess.Permit>> lossy;
        private final Map<String, Loss> losses = new ConcurrentHashMap<>();

        private record Loss(AtomicInteger left, boolean applied) {}

        @SuppressWarnings("unchecked")
        LossyPermits(LegioNode gateway) {
            this.gateway = gateway;
            this.real = gateway.memberMap(TableAccess.ACTIVE);
            this.lossy = (ConcurrentMap<String, List<TableAccess.Permit>>) Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[] {ConcurrentMap.class}, (proxy, method, args) -> {
                        var loss = losses.get(step(method.getName(), args));
                        boolean lost = loss != null && loss.left().getAndUpdate(n -> Math.max(0, n - 1)) > 0;
                        if (lost && !loss.applied()) throw new UnknownOutcomeException("Answer lost", null);
                        Object answer = method.invoke(real, args);
                        if (lost) throw new UnknownOutcomeException("Answer lost", null);
                        return answer;
                    });
        }

        /** What a write that applies is for: a replacement adds a permit when taking, removes one when releasing. */
        private String step(String method, Object[] args) {
            return switch (method) {
                case "putIfAbsent" -> real.containsKey(args[0]) ? "refused" : "taking";
                case "remove" -> args[1].equals(real.get(args[0])) ? "releasing" : "refused";
                case "replace" -> ((List<?>) args[2]).size() > ((List<?>) args[1]).size() ? "taking" : "releasing";
                default -> "reading";
            };
        }

        /** The next {@code times} writes of this step lose their answer, once applied or before they are. */
        void lose(String step, int times, boolean applied) {
            losses.put(step, new Loss(new AtomicInteger(times), applied));
        }

        TableAccess enter(String table) {
            return TableAccess.enter(gateway, lossy, table, StatementType.INSERT, Duration.ofMillis(1));
        }

        int held(String table) {
            return real.getOrDefault(table, List.of()).size();
        }
    }
}
