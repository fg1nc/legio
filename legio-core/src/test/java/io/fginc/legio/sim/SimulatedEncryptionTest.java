package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.KeyProvider;
import java.util.Map;
import java.util.Random;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * An encrypted map across a primary crash, over many seeds: sealed values are replicated and
 * moved like any bytes, and conditional writes keep working on the backups that take over. The
 * nonces come from the node's seeded random, so a seed still replays the same run.
 */
class SimulatedEncryptionTest {

    private static final int KEYS = 60;

    @Test
    void aSeedReplaysTheSameRun() {
        long first = Seeds.runOne(11, SimulatedEncryptionTest::encrypted, SimulatedEncryptionTest::crashDuringUpdates);
        long again = Seeds.runOne(11, SimulatedEncryptionTest::encrypted, SimulatedEncryptionTest::crashDuringUpdates);
        assertEquals(first, again, "same seed, same steps");
    }

    @Test
    void sealedEntriesSurviveACrashAndConditionalWritesGoOn() {
        Seeds.check(SimulatedEncryptionTest::encrypted, SimulatedEncryptionTest::crashDuringUpdates);
    }

    @Test
    void encryptedCompareAndSetKeepsTheRequestedThreshold() {
        try (var sim = encrypted(Simulation.builder(84)).build()) {
            var a = sim.start();
            var all = a.<String, Integer>map("accounts").withConsistency(Consistency.ALL);
            assertThrows(LegioException.class, () -> all.put("key", 1));
            var b = sim.start();
            sim.awaitMembers(2, a, b);
            SimulatedClusterTest.awaitRedundancy(sim, a, io.fginc.legio.Redundancy.SAFE);
            all.set("key", 1);
            assertTrue(all.replace("key", 1, 2));
            assertEquals(
                    2,
                    b.<String, Integer>map("accounts")
                            .withConsistency(Consistency.ALL)
                            .get("key"));
        }
    }

    private static Simulation.Builder encrypted(Simulation.Builder sim) {
        Random random = new Random(46);
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        byte[] hmac = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        random.nextBytes(hmac);
        KeyProvider keys =
                KeyProvider.builder().key("k1", key).current("k1").hmacKey(hmac).build();
        UnaryOperator<LegioConfig.Builder> nodes = c -> c.keyProvider(keys)
                .map("accounts", MapConfig.builder().encrypted(true).build());
        return sim.nodes(nodes);
    }

    private static void crashDuringUpdates(Simulation sim) {
        SimNode a = sim.start();
        SimNode b = sim.start();
        SimNode c = sim.start();
        sim.awaitMembers(3, a, b, c);
        LegioMap<String, Integer> onA = a.map("accounts");
        for (int i = 0; i < KEYS; i++) {
            onA.put("account-" + i, 100);
        }
        LegioMap<String, Integer> onB = b.map("accounts");
        for (int i = 0; i < KEYS; i += 2) {
            assertTrue(onB.replace("account-" + i, 100, 150), "account-" + i);
        }
        a.crash();
        sim.awaitMembers(2, b, c);
        LegioMap<String, Integer> onC = c.map("accounts");
        for (int i = 0; i < KEYS; i++) {
            onC.merge("account-" + i, 1, Integer::sum);
        }
        Map<String, Integer> all = Map.copyOf(onB);
        assertEquals(KEYS, all.size());
        for (int i = 0; i < KEYS; i++) {
            assertEquals(i % 2 == 0 ? 151 : 101, all.get("account-" + i), "account-" + i);
        }
    }
}
