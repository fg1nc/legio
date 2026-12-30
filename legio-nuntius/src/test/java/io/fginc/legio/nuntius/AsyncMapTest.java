package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.UnknownOutcomeException;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The asynchronous operations against a server that is slow, breaks or goes away. */
@Timeout(60)
class AsyncMapTest {
    private HttpServer server;
    private ExecutorService workers;
    private URI uri;
    /** Requests for a map received, whether answered or not. */
    private final AtomicInteger received = new AtomicInteger();

    private final AtomicInteger serving = new AtomicInteger();
    private final AtomicInteger most = new AtomicInteger();
    private volatile CountDownLatch open = new CountDownLatch(0);
    private volatile boolean cut;

    @BeforeEach
    void start() throws IOException {
        workers = Executors.newCachedThreadPool(task -> {
            var thread = new Thread(task, "slow-server");
            thread.setDaemon(true);
            return thread;
        });
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(workers);
        server.createContext("/health/ready", ex -> {
            try (ex) {
                ex.getResponseHeaders().set("X-Legio-Protocol", "nuntius/1");
                ex.sendResponseHeaders(200, -1);
            }
        });
        server.createContext("/", this::serve);
        server.start();
        uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    private void serve(HttpExchange ex) throws IOException {
        try (ex) {
            ex.getRequestBody().readAllBytes();
            received.incrementAndGet();
            most.accumulateAndGet(serving.incrementAndGet(), Math::max);
            open.await();
            serving.decrementAndGet();
            if (cut) return;
            byte[] answer = ex.getRequestURI().getPath().endsWith("/putAll")
                    ? new byte[0]
                    : "7".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, answer.length == 0 ? -1 : answer.length);
            ex.getResponseBody().write(answer);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    @AfterEach
    void stop() {
        open.countDown();
        server.stop(0);
        workers.shutdownNow();
    }

    private static <T> T done(CompletableFuture<T> operation) throws Exception {
        return operation.get(20, TimeUnit.SECONDS);
    }

    private static Throwable failed(CompletableFuture<?> operation) {
        return assertThrows(ExecutionException.class, () -> done(operation)).getCause();
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Timed out");
            Thread.sleep(10);
        }
    }

    /** The platform threads of this JVM but those of the server. */
    private static Set<Long> clientThreads() {
        var threads = ManagementFactory.getThreadMXBean();
        var ids = new HashSet<Long>();
        for (var info : threads.getThreadInfo(threads.getAllThreadIds()))
            if (info != null && !info.getThreadName().equals("slow-server")) ids.add(info.getThreadId());
        return ids;
    }

    @Test
    void aThousandOperationsInProgressNeedAFewThreadsAndConnections() throws Exception {
        try (var client = Nuntius.connect(uri)) {
            var map = client.map("m");
            assertEquals("7", map.get("warm up"));
            open = new CountDownLatch(1);
            var before = clientThreads();
            var reads = new ArrayList<CompletableFuture<String>>();
            for (int i = 0; i < 1000; i++) reads.add(map.getAsync("k" + i));
            await(() -> serving.get() == AsyncRequests.ON_NETWORK);
            Thread.sleep(300);
            var started = clientThreads();
            started.removeAll(before);
            int added = started.size();
            assertEquals(AsyncRequests.ON_NETWORK, serving.get());
            System.Logger log = System.getLogger(AsyncMapTest.class.getName());
            log.log(System.Logger.Level.INFO, "1000 reads in progress: {0} threads added on the client", added);
            assertTrue(added <= 2 * Runtime.getRuntime().availableProcessors() + 8, "threads added: " + added);
            open.countDown();
            for (var read : reads) assertEquals("7", done(read));
            assertEquals(AsyncRequests.ON_NETWORK, most.get(), "requests served at once");
        }
    }

    @Test
    void closingTheClientEndsEveryFutureAndSendsNoneOfThoseThatWait() throws Exception {
        for (var client : List.of(Nuntius.connect(uri), Nuntius.connect(List.of(uri), null))) {
            received.set(0);
            open = new CountDownLatch(1);
            var map = client.map("m");
            var writes = new ArrayList<CompletableFuture<Void>>();
            for (int i = 0; i < 200; i++) writes.add(map.setAsync("k" + i, "v"));
            await(() -> serving.get() == AsyncRequests.ON_NETWORK);
            client.close();
            int uncertain = 0;
            for (var write : writes) {
                Throwable failure = failed(write);
                if (failure instanceof UnknownOutcomeException) uncertain++;
                else assertInstanceOf(IllegalStateException.class, failure);
            }
            assertEquals(AsyncRequests.ON_NETWORK, uncertain, "only what was sent is uncertain");
            assertEquals(AsyncRequests.ON_NETWORK, received.get());
            assertInstanceOf(IllegalStateException.class, failed(map.getAsync("k")));
            open.countDown();
            await(() -> serving.get() == 0);
        }
    }

    @Test
    void aLostAnswerIsUncertainForAWriteAndNotForARead() throws Exception {
        try (var client = Nuntius.connect(uri)) {
            var map = client.map("m");
            cut = true;
            for (var write : List.of(
                    map.putAsync("k", "v"),
                    map.setAsync("k", "v"),
                    map.removeAsync("k"),
                    map.deleteAsync("k"),
                    map.putAllAsync(Map.of("a", "1", "b", "2"))))
                assertInstanceOf(UnknownOutcomeException.class, failed(write));
            Throwable read = failed(map.getAsync("k"));
            assertInstanceOf(LegioException.class, read);
            assertFalse(read instanceof UnknownOutcomeException, read::toString);
            cut = false;
            assertEquals("7", done(map.putAsync("k", "v")));
            assertNull(done(map.putAllAsync(Map.of("a", "1"))));
        }
    }

    @Test
    void theServerGoingAwayEndsWhatWasSentAndWhatWaits() throws Exception {
        try (var client = Nuntius.connect(uri)) {
            var map = client.map("m");
            open = new CountDownLatch(1);
            var writes = new ArrayList<CompletableFuture<?>>();
            for (int i = 0; i < LegioMap.MAX_ASYNC; i++) writes.add(map.setAsync("k" + i, "v"));
            await(() -> serving.get() == AsyncRequests.ON_NETWORK);
            server.stop(0);
            for (var write : writes) assertInstanceOf(UnknownOutcomeException.class, failed(write));
            assertInstanceOf(LegioException.class, failed(map.getAsync("k")), "every place is free again");
        }
    }

    @Test
    @SuppressWarnings("try") // a server closes on its own before the end
    void anotherServerTakesOverBeforeSendingNeverAfter() throws Exception {
        try (var a = new ServerPoolTest.Node("a");
                var b = new ServerPoolTest.Node("b");
                var client = Nuntius.connect(List.of(a.uri, b.uri), "secret")) {
            var map = client.map("cities");
            assertEquals("a", done(map.getAsync("FR")));
            a.status = 0;
            assertInstanceOf(UnknownOutcomeException.class, failed(map.putAsync("FR", "Paris")));
            assertTrue(b.calls.isEmpty(), "a write that may be applied is not sent elsewhere");
            a.ready = 503;
            assertEquals("b", done(map.getAsync("FR")));
            a.close();
            assertEquals("b", done(map.getAsync("FR")));
            b.ready = 403;
            assertInstanceOf(
                    HttpStatusException.class, failed(map.getAsync("FR")).getCause());
            b.ready = 200;
            b.protocol = "nuntius/2";
            Throwable incompatible = failed(map.putAsync("FR", "Paris"));
            assertFalse(incompatible instanceof UnknownOutcomeException, "nothing was sent");
            assertTrue(incompatible.getMessage().contains("Incompatible"), incompatible::toString);
            assertFalse(a.probeHadCredentials || b.probeHadCredentials);
        }
    }

    @Test
    void cancellingATypedOperationThatWaitsPreventsIt() throws Exception {
        try (var client = Nuntius.connect(uri)) {
            open = new CountDownLatch(1);
            var map = client.map("m", Codec.INTEGER, Codec.LONG);
            var sent = new ArrayList<CompletableFuture<Long>>();
            for (int i = 0; i < AsyncRequests.ON_NETWORK; i++) sent.add(map.putAsync(i, 1L));
            var waiting = map.putAsync(1000, 1L);
            assertTrue(waiting.cancel(true));
            assertTrue(waiting.isCancelled());
            open.countDown();
            for (var write : sent) assertEquals(7L, done(write));
            assertEquals(7L, done(map.getAsync(1)));
            assertEquals(AsyncRequests.ON_NETWORK + 1, received.get());
        }
    }

    @Test
    void callbacksDoNotRunOnTheThreadsOfTheHttpClient() throws Exception {
        try (var client = Nuntius.connect(uri)) {
            var map = client.map("m");
            open = new CountDownLatch(1);
            var thread = map.getAsync("k").thenApply(value -> {
                map.get("another"); // may wait
                return Thread.currentThread().getName();
            });
            open.countDown();
            assertFalse(done(thread).contains("HttpClient"));
        }
    }
}
