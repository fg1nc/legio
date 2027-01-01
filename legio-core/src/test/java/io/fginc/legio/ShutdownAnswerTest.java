package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.fginc.legio.internal.data.DataMessages.Backup;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import io.fginc.legio.spi.TransportFactory;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Real members that shut down while others, or their own threads, write through them. */
class ShutdownAnswerTest {

    private static final int SHUTDOWNS = 15;
    private static final int KEYS = 50;

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "shutdown-" + UUID.randomUUID();
    /** Where the members keep "counts" on disk, each write synced before its answer; {@code null}: in memory only. */
    private Path data;

    @AfterEach
    void stopAll() {
        started.forEach(l -> l.node().crash());
    }

    /**
     * The leaving member applied a merge and waits for its backup when it closes: the caller gets the
     * result, not an unknown outcome.
     */
    @Test
    void aWriteAppliedByTheLeavingMemberIsAnswered() throws Exception {
        int[] ports = TestPorts.free(3);
        BackupHold hold = new BackupHold();
        LegioNode client = start(0, ports, null);
        LegioNode backup = start(1, ports, hold);
        LegioNode leaver = start(2, ports, null);
        awaitMembers(3, List.of(client, backup, leaver));
        LegioMap<String, Integer> map = client.memberMap("counts");
        String key = keyOf(client, leaver, backup);
        map.put(key, 10);

        hold.on.set(true);
        CompletableFuture<Integer> merged = async(() -> map.merge(key, 1, Integer::sum));
        assertTrue(hold.reached.await(10, TimeUnit.SECONDS), "the leaving member applied the merge");
        CompletableFuture<Void> left = async(() -> {
            leaver.shutdown();
            return null;
        });
        awaitMembers(2, List.of(client));
        assertThrows(TimeoutException.class, () -> left.get(300, TimeUnit.MILLISECONDS));
        hold.release.countDown();
        assertEquals(11, merged.get(10, TimeUnit.SECONDS));
        left.get(10, TimeUnit.SECONDS);
        assertEquals(11, map.get(key));
    }

    /** A backup that never answers holds the shutdown for the call timeout at most. */
    @Test
    void aStuckPeerDoesNotHoldTheShutdown() throws Exception {
        int[] ports = TestPorts.free(3);
        BackupHold hold = new BackupHold();
        LegioNode client = start(0, ports, null);
        LegioNode backup = start(1, ports, hold);
        LegioNode leaver = start(2, ports, null);
        awaitMembers(3, List.of(client, backup, leaver));
        String key = keyOf(client, leaver, backup);
        hold.on.set(true);
        LegioMap<String, Integer> map = client.memberMap("counts");
        CompletableFuture<Integer> merged = async(() -> map.merge(key, 1, Integer::sum));
        assertTrue(hold.reached.await(10, TimeUnit.SECONDS));
        async(() -> {
                    leaver.shutdown();
                    return null;
                })
                .get(15, TimeUnit.SECONDS);
        assertEquals(1, merged.get(10, TimeUnit.SECONDS));
        hold.release.countDown();
    }

    /**
     * One member leaves and comes back, again and again, while the others increment counters one by one
     * and in batches: every call returns and every increment counts once.
     */
    @Test
    void repeatedShutdownsUnderLoadLoseAndRepeatNothing() throws Exception {
        shutDownUnderLoad();
    }

    /** The leaving member answers the writes that wait for a sync of its disk too. */
    @Test
    void repeatedShutdownsLoseAndRepeatNothingWhenEachWriteIsSynced(@TempDir Path directory) throws Exception {
        data = directory;
        shutDownUnderLoad();
    }

    private void shutDownUnderLoad() throws Exception {
        int[] ports = TestPorts.free(3);
        LegioNode a = start(0, ports, null);
        LegioNode b = start(1, ports, null);
        List<LegioNode> staying = List.of(a, b);
        AtomicInteger done = new AtomicInteger();
        for (int round = 0; round < SHUTDOWNS; round++) {
            LegioNode leaver = start(2, ports, null);
            awaitMembers(3, List.of(a, b, leaver));
            AtomicBoolean stop = new AtomicBoolean();
            List<CompletableFuture<Void>> callers = new ArrayList<>();
            for (int t = 0; t < 6; t++) {
                LegioMap<String, Integer> map = staying.get(t % 2).memberMap("counts");
                boolean batches = t >= 4;
                callers.add(async(() -> {
                    for (int i = 0; !stop.get(); i++) {
                        if (batches) {
                            Set<String> keys = Set.of("k" + i % KEYS, "k" + (i + 1) % KEYS, "k" + (i + 2) % KEYS);
                            map.executeOnKeys(keys, entry -> {
                                entry.setValue(entry.exists() ? entry.value() + 1 : 1);
                                return null;
                            });
                            done.addAndGet(keys.size());
                        } else {
                            map.merge("k" + i % KEYS, 1, Integer::sum);
                            done.incrementAndGet();
                        }
                    }
                    return null;
                }));
            }
            // The leaving member's own callers: each write is applied, or refused for certain.
            AtomicReference<RuntimeException> refusal = new AtomicReference<>();
            callers.add(async(() -> {
                LegioMap<String, Integer> map = leaver.memberMap("counts");
                try {
                    for (int i = 0; !stop.get(); i++) {
                        map.merge("k" + i % KEYS, 1, Integer::sum);
                        done.incrementAndGet();
                    }
                } catch (io.fginc.legio.api.UnknownOutcomeException e) {
                    throw e;
                } catch (io.fginc.legio.api.LegioException e) {
                    refusal.set(e);
                }
                return null;
            }));
            Thread.sleep(100);
            leaver.shutdown();
            stop.set(true);
            for (CompletableFuture<Void> caller : callers) caller.get(30, TimeUnit.SECONDS);
            RuntimeException refused = refusal.get();
            if (refused != null) assertEquals("Legio node is stopped", refused.getMessage());
            awaitMembers(2, staying);
            LegioMap<String, Integer> map = a.memberMap("counts");
            int total = 0;
            for (int k = 0; k < KEYS; k++) total += map.getOrDefault("k" + k, 0);
            assertEquals(done.get(), total, "after shutdown " + (round + 1));
        }
    }

    /** A key whose primary is {@code primary} and whose backup is {@code backup}. */
    private static String keyOf(LegioNode view, LegioNode primary, LegioNode backup) {
        LegioMap<String, Integer> map = view.memberMap("counts");
        List<String> owners =
                List.of(primary.localMember().uuid(), backup.localMember().uuid());
        for (int i = 0; i < 100_000; i++) {
            List<Member> replicas = view.node().partitions().table().replicas(map.partitionOf("k" + i));
            if (owners.equals(replicas.stream().map(Member::uuid).toList())) return "k" + i;
        }
        return fail("no key owned by this pair");
    }

    private static <T> CompletableFuture<T> async(java.util.function.Supplier<T> call) {
        return CompletableFuture.supplyAsync(call, task -> Thread.ofPlatform().start(task));
    }

    /** Once {@link #on}, keeps the backup writes a member receives until {@link #release}. */
    private static final class BackupHold implements TransportFactory {
        final AtomicBoolean on = new AtomicBoolean();
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @Override
        public Transport open(Settings settings) throws java.io.IOException {
            Transport tcp = TcpTransport.FACTORY.open(settings);
            return new Transport() {
                @Override
                public int port() {
                    return tcp.port();
                }

                @Override
                public void start(RequestHandler handler) {
                    tcp.start(request -> {
                        if (on.get() && ByteBuffer.wrap(request).getShort() == Backup.TYPE.id()) {
                            reached.countDown();
                            try {
                                release.await();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return handler.handle(request);
                    });
                }

                @Override
                public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
                    return tcp.request(to, payload, timeout);
                }

                @Override
                public void close() {
                    tcp.close();
                }
            };
        }
    }

    private LegioNode start(int member, int[] ports, TransportFactory transport) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(ports[member])
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .syncInterval(Duration.ofMillis(300))
                .joinWait(Duration.ofMillis(200));
        if (transport != null) builder.transportFactory(transport);
        if (data != null) {
            builder.dataDir(data.resolve("member-" + started.size())) // an empty one at each start
                    .persistIdentity(true)
                    .persistentMaps("counts")
                    .persistenceSync(LegioConfig.PersistenceSync.ALWAYS);
        }
        for (int port : ports) {
            if (port != ports[member]) builder.seeds("127.0.0.1:" + port);
        }
        LegioNode node = LegioNode.start(builder.build());
        started.add(node);
        return node;
    }

    private static void awaitMembers(int count, List<LegioNode> nodes) throws InterruptedException {
        BooleanSupplier joined =
                () -> nodes.stream().allMatch(n -> n.isReady() && n.members().size() == count);
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!joined.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "Timed out waiting for " + count + " members");
            Thread.sleep(5);
        }
    }
}
