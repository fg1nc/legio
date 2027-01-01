package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.management.HotSpotDiagnosticMXBean;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.MapStore;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The asynchronous operations of a member, over real sockets: a lite member calls, the only data
 * member holds every entry, behind a store that a test can stop.
 */
class AsyncMapTest {
    private static final int MANY = 1000;
    private static final int MAX = io.fginc.legio.api.LegioMap.MAX_ASYNC;

    /** Rows in memory; loads and writes wait for {@link #open}. */
    private static final class SlowStore implements MapStore<String, String> {
        final Map<String, String> rows = new ConcurrentHashMap<>();
        /** The keys whose call came in since {@link #hold}. */
        final Set<String> entered = ConcurrentHashMap.newKeySet();

        volatile CountDownLatch open = new CountDownLatch(0);
        volatile boolean down;

        private void enter(String key) throws IOException, InterruptedException {
            entered.add(key);
            open.await();
            if (down) throw new IOException("database down");
        }

        void hold() {
            entered.clear();
            open = new CountDownLatch(1);
        }

        @Override
        public String load(String key) throws Exception {
            enter(key);
            return rows.get(key);
        }

        @Override
        public void store(String key, String value) throws Exception {
            enter(key);
            rows.put(key, value);
        }

        @Override
        public void delete(String key) throws Exception {
            enter(key);
            rows.remove(key);
        }
    }

    private final SlowStore store = new SlowStore();
    private LegioNode data;
    private LegioNode caller;

    private LegioNode start(String cluster, int[] ports, int index, boolean lite, Duration callTimeout) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .seeds("127.0.0.1:" + ports[0])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .callTimeout(callTimeout)
                .operationTimeout(Duration.ofSeconds(20))
                .map(
                        "stored",
                        MapConfig.builder()
                                .store(MapStoreConfig.builder(store).build())
                                .build())
                .liteMember(lite)
                .build());
    }

    private void open() throws Exception {
        open(Duration.ofSeconds(20));
    }

    private void open(Duration callTimeout) throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "async-" + UUID.randomUUID();
        data = start(cluster, ports, 0, false, callTimeout);
        caller = start(cluster, ports, 1, true, callTimeout);
        await("two members", () -> caller.members().size() == 2 && caller.isReady());
    }

    @AfterEach
    void close() {
        store.open.countDown();
        if (caller != null) caller.close();
        if (data != null) data.close();
    }

    private static void await(String what, BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Timed out: " + what);
            Thread.sleep(10);
        }
    }

    private static <T> T done(CompletableFuture<T> operation) throws Exception {
        return operation.get(20, TimeUnit.SECONDS);
    }

    private static Throwable failed(CompletableFuture<?> operation) {
        return assertThrows(ExecutionException.class, () -> done(operation)).getCause();
    }

    private static long named(String dump, String name) {
        return dump.lines().filter(line -> line.contains('"' + name)).count();
    }

    /** Every thread of this JVM, virtual ones included. */
    private static String threads(Path directory) throws IOException {
        Path file = directory.resolve(UUID.randomUUID() + ".txt");
        ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
                .dumpThreads(file.toString(), HotSpotDiagnosticMXBean.ThreadDumpFormat.TEXT_PLAIN);
        return Files.readString(file);
    }

    /**
     * A thousand reads wait for the primary: a thread each with the synchronous call, none on the caller with
     * the asynchronous one. The primary holds its own threads, one per request it serves.
     */
    @Test
    void aThousandOperationsInProgressHoldNoThreadOfTheCaller(@TempDir Path directory) throws Exception {
        open();
        LegioMap<String, String> map = caller.memberMap("stored");
        for (int i = 0; i < MANY; i++) store.rows.put("k" + i, "v" + i);
        assertNull(map.get("warm up"));
        var platform = ManagementFactory.getThreadMXBean();

        store.hold();
        int before = platform.getThreadCount();
        var reads = new ArrayList<CompletableFuture<String>>();
        for (int i = 0; i < MANY; i++) reads.add(map.getAsync("k" + i));
        await("every request with the primary", () -> store.entered.size() == MANY);
        String dump = threads(directory);
        long async = named(dump, "legio-map-async");
        int added = platform.getThreadCount() - before;
        store.open.countDown();
        for (int i = 0; i < MANY; i++) assertEquals("v" + i, done(reads.get(i)));

        map.clear();
        store.hold();
        var waiting = new ArrayList<Thread>();
        for (int i = 0; i < MANY; i++) {
            String key = "k" + i;
            waiting.add(Thread.ofVirtual().name("sync-read").start(() -> map.get(key)));
        }
        await("every request with the primary", () -> store.entered.size() == MANY);
        long sync = named(threads(directory), "sync-read");
        store.open.countDown();
        for (Thread thread : waiting) thread.join();

        System.Logger log = System.getLogger(AsyncMapTest.class.getName());
        log.log(
                System.Logger.Level.INFO,
                "{0} reads in progress: {1} threads with getAsync, {2} with get; platform threads added: {3}",
                MANY,
                async,
                sync,
                added);
        assertEquals(MANY, sync, "one thread per synchronous read: the dump sees them");
        assertEquals(0, async, "threads held by the asynchronous reads");
        assertTrue(added <= 16, "platform threads added: " + added);
    }

    @Test
    void beyondTheLimitNothingIsSentAndEveryPlaceComesBack() throws Exception {
        open();
        LegioMap<String, String> map = caller.memberMap("stored");
        LegioMap<String, String> other = caller.memberMap("another");
        store.hold();
        var writes = new ArrayList<CompletableFuture<Void>>();
        for (int i = 0; i < MAX; i++) writes.add(map.setAsync("k" + i, "v"));

        var refused = other.setAsync("k", "v"); // the limit is the member's, not the map's
        assertInstanceOf(RejectedExecutionException.class, refused.exceptionNow());
        assertInstanceOf(
                RejectedExecutionException.class,
                caller.map("another").getAsync("k").exceptionNow());
        // The primary writes one key of a partition at a time, in any order.
        await("a write with the primary", () -> !store.entered.isEmpty());
        String sent = store.entered.iterator().next();
        assertTrue(writes.remove(Integer.parseInt(sent.substring(1))).cancel(true));
        assertInstanceOf(
                RejectedExecutionException.class, other.getAsync("k").exceptionNow(), "a cancelled write goes on");

        store.open.countDown();
        for (var write : writes) done(write);
        await("the cancelled write", () -> "v".equals(store.rows.get(sent)));
        assertEquals(MAX, store.rows.size());
        assertNull(other.get("k"), "the refused write was not sent");
        for (int round = 0; round < 2; round++) {
            var again = new ArrayList<CompletableFuture<String>>();
            for (int i = 0; i < MAX; i++) again.add(map.getAsync("k" + i));
            for (var read : again) assertEquals("v", done(read));
        }
    }

    @Test
    void theResultsAreThoseOfTheSynchronousCallsForAnyType() throws Exception {
        open();
        LegioMap<Integer, List<String>> map = caller.memberMap("objects");
        assertNull(done(map.getAsync(1)));
        assertNull(done(map.putAsync(1, List.of("a"))));
        assertEquals(List.of("a"), done(map.putAsync(1, List.of("b"))));
        done(map.setAsync(1, List.of("c")));
        assertEquals(List.of("c"), done(map.getAsync(1)));
        assertEquals(List.of("c"), done(map.removeAsync(1)));
        assertFalse(done(map.deleteAsync(1)));
        var entries = new java.util.HashMap<Integer, List<String>>();
        for (int i = 0; i < 500; i++) entries.put(i, List.of("v" + i));
        done(map.putAllAsync(entries));
        done(map.putAllAsync(Map.of()));
        assertEquals(entries, map.getAll(entries.keySet()));
        assertTrue(done(map.deleteAsync(1)));
        assertThrows(NullPointerException.class, () -> map.getAsync(null));
        assertThrows(NullPointerException.class, () -> map.putAsync(1, null));
        assertThrows(NullPointerException.class, () -> map.setAsync(1, null));
        assertThrows(
                LegioException.class,
                () -> caller.<String, Object>memberMap("objects").setAsync("k", new Object()));
    }

    /** The data member is its own primary: the operation runs there, not on the caller's thread. */
    @Test
    void thePrimaryItselfDoesNotWaitForItsStore() throws Exception {
        open();
        LegioMap<String, String> map = data.memberMap("stored");
        store.hold();
        var write = map.putAsync("k", "v");
        var batch = map.putAllAsync(Map.of("a", "1"));
        assertFalse(write.isDone());
        assertFalse(batch.isDone());
        store.open.countDown();
        assertNull(done(write));
        done(batch);
        assertEquals(Map.of("k", "v", "a", "1"), store.rows);
    }

    @Test
    void aRefusalOfTheStoreIsTheFailureOfTheFuture() throws Exception {
        open();
        LegioMap<String, String> map = caller.memberMap("stored");
        store.down = true;
        for (var refused : List.of(map.setAsync("k", "v"), map.getAsync("k"), map.putAllAsync(Map.of("k", "v")))) {
            Throwable failure = failed(refused);
            assertInstanceOf(LegioException.class, failure);
            assertTrue(failure.getMessage().contains("database down"), failure::toString);
        }
        store.down = false;
        assertNull(map.get("k"));
    }

    @Test
    void aCallbackRunsOnAThreadThatMayWait() throws Exception {
        open();
        LegioMap<String, String> map = caller.memberMap("stored");
        store.hold();
        var read = map.getAsync("k").thenApply(value -> {
            assertTrue(Thread.currentThread().isVirtual());
            assertTrue(Thread.currentThread().getName().startsWith("legio-map-async"));
            return map.put("k", "from the callback");
        });
        store.open.countDown();
        assertNull(done(read));
        assertEquals("from the callback", map.get("k"));
    }

    @Test
    void stoppingTheMemberEndsEveryFuture() throws Exception {
        // close drains unanswered TCP requests for one call timeout. Keep the operation timeout at 20 s.
        open(Duration.ofSeconds(2));
        LegioMap<String, String> map = caller.memberMap("stored");
        store.hold();
        var running = new ArrayList<CompletableFuture<?>>();
        for (int i = 0; i < 100; i++) {
            running.add(map.getAsync("r" + i));
            running.add(map.setAsync("w" + i, "v"));
            running.add(map.putAllAsync(Map.of("b" + i, "v")));
        }
        await("an operation in the store", () -> !store.entered.isEmpty());
        assertTrue(running.stream().noneMatch(CompletableFuture::isDone));
        caller.close();
        for (var operation : running) assertInstanceOf(LegioException.class, failed(operation));
        assertInstanceOf(LegioException.class, failed(map.getAsync("k")));
    }

    @Test
    void theTrafficOfTheMemberCountsThem() throws Exception {
        open();
        LegioMap<String, String> map = caller.memberMap("stored");
        done(map.setAsync("k", "v"));
        done(map.getAsync("k"));
        done(map.putAllAsync(Map.of("a", "1", "b", "2"))); // one call
        done(caller.map("stored").putAllAsync(Map.of("a", "1", "b", "2"))); // one checked write per entry
        store.down = true;
        assertThrows(CompletionException.class, () -> map.setAsync("k", "w").join());
        String self = caller.localMember().uuid();
        var traffic = done(caller.mapTraffic(self, caller.memberGenerations().get(self)));
        assertEquals(1, traffic.javaReads().samples());
        assertEquals(4, traffic.javaWrites().samples());
        assertEquals(1, traffic.javaWrites().errors());
    }
}
