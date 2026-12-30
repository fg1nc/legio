package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What {@link LegioCountDownLatch} promises, played the same way on a CP member, a lite member and the
 * client, on a cluster of three CP members and a lite one, also while the leader or the majority is
 * out of reach.
 */
@Timeout(120)
class CommonCountDownLatchContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final String OPERATOR = "operator-contract-123456";
    private static final HttpSecurity SECURITY = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", OPERATOR));

    private static final int NOBODY = 0;
    private static final int EVERYBODY = -1;
    /** The port of the member cut off from the others, or everybody from everybody. */
    private static volatile int isolated = NOBODY;

    private static LegioNode first;
    private static LegioNode second;
    /** Changes no latch, so that its CP session is still to open in one test. */
    private static LegioNode third;

    private static LegioNode lite;
    private static HttpApi firstApi;
    private static HttpApi secondApi;
    private static Legio client;
    private static Legio failover;

    private record Cuttable(Transport real, int self) implements Transport {
        public int port() {
            return real.port();
        }

        public void start(RequestHandler handler) {
            real.start(handler);
        }

        public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
            int cut = isolated;
            boolean lost = to.port() != self && (cut == EVERYBODY || cut == self || cut == to.port());
            return lost
                    ? CompletableFuture.failedFuture(new ConnectException("cut"))
                    : real.request(to, payload, timeout);
        }

        public void close() {
            real.close();
        }
    }

    private static LegioConfig.Builder config(String cluster, int port) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .port(port)
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false);
    }

    private static LegioNode start(String cluster, int[] ports, int index, boolean liteMember) {
        return LegioNode.start(config(cluster, ports[index])
                .seeds("127.0.0.1:" + ports[0], "127.0.0.1:" + ports[1])
                .liteMember(liteMember)
                .cpMemberCount(3)
                .operationTimeout(Duration.ofSeconds(8))
                .probeInterval(Duration.ofMillis(200))
                .probeTimeout(Duration.ofMillis(100))
                .syncInterval(Duration.ofMillis(500))
                .suspicionTimeout(Duration.ofSeconds(1))
                .transportFactory(settings -> new Cuttable(TcpTransport.FACTORY.open(settings), ports[index]))
                .build());
    }

    @BeforeAll
    static void open() throws Exception {
        int[] ports = TestPorts.free(4);
        String cluster = UUID.randomUUID().toString();
        first = start(cluster, ports, 0, false);
        second = start(cluster, ports, 1, false);
        third = start(cluster, ports, 2, false);
        lite = start(cluster, ports, 3, true);
        awaitWholeCluster();
        firstApi = HttpApi.local(first, SECURITY, false);
        secondApi = HttpApi.local(second, SECURITY, false);
        client = Nuntius.connect(uri(firstApi), OPERATOR);
        failover = Nuntius.connect(List.of(uri(firstApi), uri(secondApi)), OPERATOR);
    }

    @AfterAll
    static void close() {
        for (AutoCloseable open :
                new AutoCloseable[] {failover, client, secondApi, firstApi, lite, third, second, first}) {
            try {
                if (open != null) open.close();
            } catch (Exception ignored) {
                // the others still have to be closed
            }
        }
    }

    private static void awaitWholeCluster() throws Exception {
        await(() ->
                Stream.of(first, second, third, lite).allMatch(n -> n.members().size() == 4 && n.isReady()));
        // A member cut off for long leaves the CP group for a while. With two members left, one more
        // cut would take the majority away.
        await(() -> Stream.of(first, second, third)
                .flatMap(n -> n.cp().groups().stream())
                .filter(g -> g.name().equals("cp-structures"))
                .allMatch(g -> g.leader() != null && g.members().size() == 3));
        await(() -> leader(null) != null);
    }

    /** The leader of the CP structures seen by a CP member that is not {@code except}, itself excluded. */
    private static Member leader(Member except) {
        return Stream.of(first, second, third)
                .filter(n -> !n.localMember().equals(except))
                .flatMap(n -> n.cp().groups().stream())
                .filter(g -> g.name().equals("cp-structures"))
                .map(CpGroupInfo::leader)
                .filter(m -> m != null && !m.equals(except))
                .findFirst()
                .orElse(null);
    }

    private static URI uri(HttpApi api) {
        return URI.create("http://127.0.0.1:" + api.port());
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() >= end) fail("Timed out");
            Thread.sleep(10);
        }
    }

    private static Legio legio(Mode mode) {
        return switch (mode) {
            case MEMBER -> first;
            case LITE -> lite;
            case CLIENT -> client;
            case CLIENT_WITH_FAILOVER -> failover;
        };
    }

    /** A latch no other test uses. */
    private static String name() {
        return "contract-é/" + UUID.randomUUID();
    }

    private static Future<Boolean> waiting(ExecutorService threads, Legio legio, String name) {
        return threads.submit(() -> legio.countDownLatch(name).await(Duration.ofMinutes(5)));
    }

    @ParameterizedTest
    @EnumSource
    void everyOperationAnswersAsDocumentedAndEveryModeSeesIt(Mode mode) throws Exception {
        String name = name();
        var legio = legio(mode);
        assertTrue(legio.capabilities().contains(Capabilities.COUNT_DOWN_LATCH));
        var latch = legio.countDownLatch(name);
        assertEquals(0, latch.getCount());
        assertTrue(latch.await(Duration.ZERO), "nothing to wait for");
        latch.countDown();
        assertEquals(0, latch.getCount(), "never below zero");
        assertTrue(latch.trySetCount(Integer.MAX_VALUE));
        for (Mode other : Mode.values())
            assertEquals(Integer.MAX_VALUE, legio(other).countDownLatch(name).getCount(), other.name());
        assertFalse(latch.trySetCount(1), "a round is open");
        latch.countDown();
        assertEquals(Integer.MAX_VALUE - 1, latch.getCount());
        assertFalse(latch.await(Duration.ZERO));

        var next = legio.countDownLatch(name());
        assertTrue(next.trySetCount(1));
        next.countDown();
        assertTrue(next.await(Duration.ofMinutes(5)));
        assertTrue(next.trySetCount(2), "the next round");
        assertEquals(2, next.getCount());
    }

    /** The callers of every mode wait for each round; the next round opens while they are being answered. */
    @Test
    void aRoundEndedByAnyModeReleasesTheWaitersOfAll() throws Exception {
        String name = name();
        var threads = Executors.newVirtualThreadPerTaskExecutor();
        try {
            for (Mode last : Mode.values()) {
                var latch = legio(last).countDownLatch(name);
                assertTrue(latch.trySetCount(Mode.values().length));
                List<Future<Boolean>> waiters = new ArrayList<>();
                for (int i = 0; i < 40; i++)
                    waiters.add(waiting(threads, legio(Mode.values()[i % Mode.values().length]), name));
                for (Mode mode : Mode.values())
                    if (mode != last) legio(mode).countDownLatch(name).countDown();
                assertEquals(1, latch.getCount());
                assertTrue(waiters.stream().noneMatch(Future::isDone), "nobody goes on before zero");
                latch.countDown();
                for (var waiter : waiters) assertTrue(waiter.get(30, TimeUnit.SECONDS));
            }
        } finally {
            threads.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource
    void aWaitEndsAtItsLimit(Mode mode) throws Exception {
        var latch = legio(mode).countDownLatch(name());
        latch.trySetCount(1);
        long start = System.nanoTime();
        assertFalse(latch.await(Duration.ofMillis(300)));
        assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(299), "not before");
        assertEquals(1, latch.getCount());
    }

    @ParameterizedTest
    @EnumSource
    void anInterruptedWaitStops(Mode mode) throws Exception {
        var latch = legio(mode).countDownLatch(name());
        latch.trySetCount(1);
        var thrown = new CompletableFuture<Throwable>();
        Thread waiter = Thread.ofVirtual().start(() -> {
            try {
                latch.await(Duration.ofMinutes(5));
                thrown.complete(null);
            } catch (Throwable e) {
                thrown.complete(e);
            }
        });
        waiter.interrupt();
        assertInstanceOf(InterruptedException.class, thrown.get(30, TimeUnit.SECONDS));
        latch.countDown();
        assertEquals(0, latch.getCount());
    }

    @ParameterizedTest
    @EnumSource
    void whatIsInvalidIsRefusedAndChangesNothing(Mode mode) {
        var legio = legio(mode);
        var latch = legio.countDownLatch(name());
        for (int count : new int[] {0, -1, Integer.MIN_VALUE})
            assertThrows(IllegalArgumentException.class, () -> latch.trySetCount(count));
        for (Duration timeout :
                List.of(Duration.ofMillis(-1), Duration.ofMinutes(5).plusMillis(1)))
            assertThrows(IllegalArgumentException.class, () -> latch.await(timeout));
        assertThrows(NullPointerException.class, () -> latch.await(null));
        assertEquals(0, latch.getCount());
        for (String name : List.of("", " ", "__legio.x", "a\nb", "\ud800"))
            assertThrows(IllegalArgumentException.class, () -> legio.countDownLatch(name));
        assertThrows(NullPointerException.class, () -> legio.countDownLatch(null));
        // A client learns the length limit of a name from its server.
        assertThrows(
                IllegalArgumentException.class,
                () -> legio.countDownLatch("x".repeat(70_000)).trySetCount(1));
    }

    /** A request written by hand gets the same bounds as the clients, and no other route answers. */
    @Test
    void theServerChecksTheCountTheWaitAndTheOperation() throws Exception {
        String name = name();
        assertEquals(400, status("try-set-count", name, 0));
        assertEquals(400, status("try-set-count", name, 1L << 40));
        assertEquals(400, status("try-set-count", name));
        assertEquals(400, status("await", name, 300_001));
        assertEquals(400, status("await", name, -1));
        assertEquals(400, status("await", name, "soon"));
        assertEquals(400, status("count-down", "__legio.x"));
        assertEquals(404, status("destroy", name));
        assertEquals(200, status("get-count", name));
        assertEquals(0, first.countDownLatch(name).getCount());
    }

    private static int status(String operation, Object... fields) throws Exception {
        try (var http = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(uri(firstApi).resolve("/portable/latch/" + operation))
                    .header("Authorization", "Bearer " + OPERATOR)
                    .POST(HttpRequest.BodyPublishers.ofString(ServiceWire.fields(fields)))
                    .build();
            return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        }
    }

    /**
     * Runs {@code call} again as long as it says that nothing changed: a member that finds no majority for
     * the operation timeout says so, which a slow machine can meet while the leader is cut off. That a wait
     * goes on through a change of leader is checked in virtual time, by the simulated tests of the latches.
     */
    private static <T> T patiently(Callable<T> call) throws Exception {
        while (true) {
            try {
                return call.call();
            } catch (UnknownOutcomeException uncertain) {
                throw uncertain;
            } catch (LegioException noMajority) {
                Thread.sleep(10); // InterruptedException ends the loop when the test is over
            }
        }
    }

    /**
     * Rounds of one party, one after the other, while the leader is cut off, then back; a caller waits on
     * another latch meanwhile.
     */
    @ParameterizedTest
    @EnumSource
    void roundsGoOnThroughAChangeOfLeader(Mode mode) throws Exception {
        String name = name();
        String held = name();
        var latch = legio(mode).countDownLatch(name);
        Member old = leader(null);
        var progress = new AtomicInteger();
        var stop = new AtomicBoolean();
        var threads = Executors.newVirtualThreadPerTaskExecutor();
        try {
            assertTrue(second.countDownLatch(held).trySetCount(1));
            var waiter = threads.submit(
                    () -> patiently(() -> legio(mode).countDownLatch(held).await(Duration.ofMinutes(5))));
            var rounds = threads.submit(() -> {
                boolean uncertain = false;
                while (!stop.get()) {
                    while (patiently(latch::getCount) == 0) {
                        try {
                            assertTrue(
                                    patiently(() -> latch.trySetCount(1)) || uncertain,
                                    "only this thread opens rounds");
                        } catch (UnknownOutcomeException slowElection) {
                            uncertain = true;
                        }
                    }
                    assertEquals(1, patiently(latch::getCount));
                    while (patiently(latch::getCount) > 0) {
                        try {
                            patiently(() -> {
                                latch.countDown();
                                return null;
                            });
                        } catch (UnknownOutcomeException slowElection) {
                            // alone in its round, it may count again: the count never goes below zero
                        }
                    }
                    assertTrue(patiently(() -> latch.await(Duration.ofMinutes(5))), "the round is over");
                    progress.incrementAndGet();
                }
                return null;
            });
            try {
                await(() -> progress.get() > 3 || rounds.isDone());
                isolated = old.address().port();
                await(() -> leader(old) != null || rounds.isDone());
            } finally {
                isolated = NOBODY;
            }
            int resumed = progress.get();
            await(() -> progress.get() > resumed + 3 || rounds.isDone());
            stop.set(true);
            rounds.get(60, TimeUnit.SECONDS);
            assertFalse(waiter.isDone(), "the change of leader does not end a wait");
            lite.countDownLatch(held).countDown();
            assertTrue(waiter.get(30, TimeUnit.SECONDS));
        } finally {
            threads.shutdownNow(); // a wait still in progress would hide the failure
        }
        awaitWholeCluster();
    }

    @ParameterizedTest
    @EnumSource
    void withoutAMajorityAChangeIsUncertainAndAWaitFails(Mode mode) throws Exception {
        var latch = legio(mode).countDownLatch(name());
        latch.trySetCount(2); // the session of the member is open
        isolated = EVERYBODY;
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var set = threads.submit(() -> latch.trySetCount(9));
            var failure = assertThrows(ExecutionException.class, set::get);
            assertInstanceOf(UnknownOutcomeException.class, failure.getCause());
            for (var unchanged : List.<Future<?>>of(
                    threads.submit(latch::countDown), // the open round could not be read
                    threads.submit(latch::getCount),
                    threads.submit(() -> latch.await(Duration.ofMinutes(5))))) {
                var failed = assertThrows(ExecutionException.class, unchanged::get);
                assertInstanceOf(LegioException.class, failed.getCause());
                assertFalse(failed.getCause() instanceof UnknownOutcomeException, "nothing was sent");
            }
        } finally {
            isolated = NOBODY;
        }
        awaitWholeCluster();
        assertEquals(2, latch.getCount());
        latch.countDown();
        assertEquals(1, latch.getCount());
    }

    @Test
    void theSameViewGoesOnThroughAnotherServerOnceTheFirstIsGone() throws Exception {
        String name = name();
        var gone = HttpApi.local(first, SECURITY, false);
        try (var remote = Nuntius.connect(List.of(uri(gone), uri(secondApi)), OPERATOR)) {
            var latch = remote.countDownLatch(name);
            assertTrue(latch.trySetCount(2));
            gone.close();
            assertEquals(2, latch.getCount());
            latch.countDown();
            assertFalse(latch.await(Duration.ofMillis(50)));
            lite.countDownLatch(name).countDown();
            assertTrue(latch.await(Duration.ofMinutes(5)));
        } finally {
            gone.close();
        }
    }

    /** The member behind the server never got a CP session: nothing was sent, and the client is told so. */
    @Test
    void aChangeThatCouldNotBeSentIsReportedAsCertainByTheClientToo() throws Exception {
        String name = name();
        try (var api = HttpApi.local(third, SECURITY, false);
                var remote = Nuntius.connect(uri(api), OPERATOR)) {
            isolated = EVERYBODY;
            try {
                var failure = assertThrows(
                        LegioException.class, () -> remote.countDownLatch(name).trySetCount(1));
                assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
            } finally {
                isolated = NOBODY;
            }
            awaitWholeCluster();
            assertEquals(0, first.countDownLatch(name).getCount());
        }
    }

    @Test
    void aClientNeedsTheOperatorToken() {
        for (String token : new String[] {null, "not-the-operator"}) {
            try (var stranger = Nuntius.connect(uri(firstApi), token)) {
                var latch = stranger.countDownLatch(name());
                for (Executable call : List.<Executable>of(
                        () -> latch.trySetCount(1),
                        latch::countDown,
                        latch::getCount,
                        () -> latch.await(Duration.ofMinutes(5)))) {
                    var refused = assertThrows(LegioException.class, call);
                    assertFalse(refused instanceof UnknownOutcomeException, refused.toString());
                    assertInstanceOf(HttpStatusException.class, refused.getCause());
                }
            }
        }
    }

    /** A server without credentials serves maps on the loopback interface, not the CP structures. */
    @Test
    void anOpenServerRefusesLatches() throws Exception {
        try (var api = HttpApi.local(first);
                var anonymous = Nuntius.connect(uri(api))) {
            var refused = assertThrows(
                    LegioException.class, () -> anonymous.countDownLatch(name()).trySetCount(1));
            assertEquals(403, ((HttpStatusException) refused.getCause()).statusCode());
        }
    }

    @Test
    void withoutCpMembersEveryModeSaysSo() throws Exception {
        int port = TestPorts.free(1)[0];
        try (var alone = LegioNode.start(
                        config(UUID.randomUUID().toString(), port).build());
                var api = HttpApi.local(alone, SECURITY, false);
                var remote = Nuntius.connect(uri(api), OPERATOR)) {
            assertThrows(IllegalStateException.class, () -> alone.countDownLatch("l"));
            var latch = remote.countDownLatch("l");
            assertThrows(IllegalStateException.class, latch::getCount);
            assertThrows(IllegalStateException.class, latch::countDown);
            assertThrows(IllegalStateException.class, () -> latch.await(Duration.ZERO));
        }
    }
}
