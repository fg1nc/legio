package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A member pinned to the legacy wire format (protocol 1) next to members on the current one: every
 * message, including those that gained fields, crosses both kinds of connection.
 */
class MixedProtocolTest {

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "mixed-" + UUID.randomUUID();

    @AfterEach
    void stopAll() {
        started.forEach(LegioNode::shutdown);
    }

    @Test
    void listenersStatisticsAndExpiryWorkAcrossProtocolVersions() {
        int[] ports = TestPorts.free(3);
        LegioNode legacy = start(ports[0], 1, ports);
        LegioNode current = start(ports[1], 2, ports);
        LegioNode third = start(ports[2], 2, ports);
        await(
                "3 members",
                () -> List.of(legacy, current, third).stream()
                        .allMatch(n -> n.isReady() && n.members().size() == 3));

        AtomicInteger onLegacy = new AtomicInteger();
        AtomicInteger onCurrent = new AtomicInteger();
        LegioMap<Integer, String> fromLegacy = legacy.memberMap("orders");
        LegioMap<Integer, String> fromCurrent = current.memberMap("orders");
        ListenerRegistration withValues = fromLegacy.addEntryListener(e -> onLegacy.incrementAndGet(), true);
        ListenerRegistration keysOnly = fromCurrent.addEntryListener(e -> onCurrent.incrementAndGet(), false);
        for (int i = 0; i < 100; i++) {
            (i % 2 == 0 ? fromLegacy : fromCurrent).put(i, "v" + i);
        }
        await("100 events on each listener", () -> onLegacy.get() == 100 && onCurrent.get() == 100);

        for (LegioNode node : List.of(legacy, current, third)) {
            MapStats stats = node.<Integer, String>memberMap("orders").stats();
            assertEquals(100, stats.entries());
            assertEquals(100, stats.puts());
            assertEquals(200, stats.events(), "one event per listener reached");
            assertEquals(2, stats.listeners());
        }

        // Expiry: the primaries send Discard to the backups, with the events they gave out.
        for (int i = 0; i < 10; i++) {
            fromLegacy.put(1000 + i, "short", Duration.ofMillis(200));
        }
        await("10 puts and 10 expirations on each listener", () -> onLegacy.get() == 120 && onCurrent.get() == 120);
        await(
                "expired copies gone",
                () -> fromCurrent.stats().entries() == 100
                        && third.<Integer, String>memberMap("orders").stats().backupEntries() == 100);
        withValues.close();
        keysOnly.close();
    }

    private LegioNode start(int port, int protocol, int... seedPorts) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .protocolVersion(protocol)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .joinWait(Duration.ofMillis(200))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seedPorts) {
            if (seed != port) {
                builder.seeds("127.0.0.1:" + seed);
            }
        }
        LegioNode legio = LegioNode.start(builder.build());
        started.add(legio);
        return legio;
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("Timed out waiting for " + what);
    }
}
