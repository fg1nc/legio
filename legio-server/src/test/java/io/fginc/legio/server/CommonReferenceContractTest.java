package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import java.net.ConnectException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What {@link LegioReference} promises, played the same way on a CP member, a lite member and the
 * client, on a cluster of three CP members and a lite one, also while the leader or the majority is
 * out of reach.
 */
@Timeout(120)
class CommonReferenceContractTest {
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
    /** Changes no reference, so that its CP session is still to open in one test. */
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

    /** A reference no other test uses. */
    private static String name() {
        return "contract-é/" + UUID.randomUUID();
    }

    @ParameterizedTest
    @EnumSource
    void everyOperationAnswersAsDocumentedAndEveryModeSeesIt(Mode mode) {
        String name = name();
        var legio = legio(mode);
        assertTrue(legio.capabilities().contains(Capabilities.ATOMIC_REFERENCE));
        var reference = legio.atomicReference(name);
        assertNull(reference.get());
        assertFalse(reference.compareAndSet("", "x"), "the empty text is not null");
        assertTrue(reference.compareAndSet(null, "a\r\n\u0000東京"));
        for (Mode other : Mode.values())
            assertEquals("a\r\n\u0000東京", legio(other).atomicReference(name).get(), other.name());
        assertFalse(reference.compareAndSet(null, "b"));
        assertEquals("a\r\n\u0000東京", reference.getAndSet(""));
        assertEquals("", reference.get());
        assertEquals("", reference.getAndSet(null));
        assertNull(reference.getAndSet("c"));
        reference.set("d");
        assertTrue(reference.compareAndSet("d", null));
        assertNull(second.atomicReference(name).get());
        reference.set(null);
        assertNull(reference.get());
    }

    /** A value whose codec always writes the fields in the same order. */
    private record Owner(String node, long epoch) {
        static final Codec<Owner> CODEC = Codec.of(o -> o.epoch + ":" + o.node, text -> {
            int colon = text.indexOf(':');
            return new Owner(text.substring(colon + 1), Long.parseLong(text.substring(0, colon)));
        });
    }

    @ParameterizedTest
    @EnumSource
    void typedValuesAreComparedByTheirEncodedBytes(Mode mode) {
        String name = name();
        var owner = legio(mode).atomicReference(name, Owner.CODEC);
        assertNull(owner.get());
        assertTrue(owner.compareAndSet(null, new Owner("a", 1)));
        assertEquals("1:a", second.atomicReference(name).get());
        assertTrue(owner.compareAndSet(new Owner("a", 1), new Owner("b", 2)), "another object, the same bytes");
        assertEquals(new Owner("b", 2), owner.getAndSet(new Owner("c", 3)));
        assertEquals(new Owner("c", 3), lite.atomicReference(name, Owner.CODEC).get());

        var calls = new AtomicInteger();
        Codec<String> unstable = Codec.of(v -> v + "#" + calls.incrementAndGet(), text -> text.split("#")[0]);
        var varying = legio(mode).atomicReference(name(), unstable);
        varying.set("same");
        assertEquals("same", varying.get());
        assertFalse(varying.compareAndSet("same", "other"), "equal values, different bytes");
        assertEquals("same", varying.get());
    }

    @ParameterizedTest
    @EnumSource
    void whatCannotBeStoredIsRefusedAndChangesNothing(Mode mode) {
        var legio = legio(mode);
        var reference = legio.atomicReference(name());
        String largest = "é".repeat(LegioReference.MAX_BYTES / 2);
        reference.set(largest);
        assertEquals(largest, reference.get());
        for (String value : List.of(largest + "a", "\ud800")) {
            assertThrows(IllegalArgumentException.class, () -> reference.set(value));
            assertThrows(IllegalArgumentException.class, () -> reference.getAndSet(value));
            assertThrows(IllegalArgumentException.class, () -> reference.compareAndSet(largest, value));
            assertThrows(IllegalArgumentException.class, () -> reference.compareAndSet(value, "x"));
        }
        assertEquals(largest, reference.get());
        for (String name : List.of("", " ", "__legio.x", "a\nb", "\ud800"))
            assertThrows(IllegalArgumentException.class, () -> legio.atomicReference(name));
        assertThrows(NullPointerException.class, () -> legio.atomicReference(null));
        // A client learns the length limit of a name from its server.
        assertThrows(
                IllegalArgumentException.class,
                () -> legio.atomicReference("x".repeat(70_000)).set("x"));
    }

    @Test
    void ofTheConcurrentReplacementsOfOneValueExactlyOneSucceedsWhateverTheMode() throws Exception {
        String name = name();
        String current = null;
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int round = 0; round < 40; round++) {
                String expected = current;
                var together = new CyclicBarrier(Mode.values().length);
                List<Future<String>> calls = new ArrayList<>();
                for (Mode mode : Mode.values()) {
                    String mine = mode + "-" + round;
                    calls.add(threads.submit(() -> {
                        var reference = legio(mode).atomicReference(name);
                        together.await(20, TimeUnit.SECONDS);
                        return reference.compareAndSet(expected, mine) ? mine : null;
                    }));
                }
                List<String> winners = new ArrayList<>();
                for (var call : calls) {
                    String winner = call.get(30, TimeUnit.SECONDS);
                    if (winner != null) winners.add(winner);
                }
                assertEquals(1, winners.size(), () -> "winners " + winners);
                current = winners.getFirst();
                assertEquals(current, lite.atomicReference(name).get());
            }
        }
    }

    /** Counts by replacing each value by the next one: a change lost or made twice breaks the chain. */
    @ParameterizedTest
    @EnumSource
    void replacementsGoOnThroughAChangeOfLeader(Mode mode) throws Exception {
        var reference = legio(mode).atomicReference(name(), Codec.INTEGER);
        reference.set(0);
        Member old = leader(null);
        var progress = new AtomicInteger();
        var stop = new AtomicBoolean();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var counting = threads.submit(() -> {
                int value = 0;
                boolean lost = false;
                while (!stop.get() || lost) {
                    try {
                        boolean replaced = reference.compareAndSet(value, value + 1);
                        // Refused after a lost answer: the lost attempt made the replacement.
                        assertTrue(replaced || lost && reference.get() == value + 1, "replacement of " + value);
                        lost = false;
                        progress.set(++value);
                    } catch (UnknownOutcomeException slowElection) {
                        lost = true;
                    }
                }
                return value;
            });
            try {
                await(() -> progress.get() > 5 || counting.isDone());
                isolated = old.address().port();
                await(() -> leader(old) != null || counting.isDone());
            } finally {
                isolated = NOBODY;
            }
            int resumed = progress.get();
            await(() -> progress.get() > resumed + 5 || counting.isDone());
            stop.set(true);
            int last = counting.get(30, TimeUnit.SECONDS);
            assertEquals(last, reference.get());
        }
        awaitWholeCluster();
    }

    @ParameterizedTest
    @EnumSource
    void withoutAMajorityAChangeIsUncertainAndAReadFails(Mode mode) throws Exception {
        var legio = legio(mode);
        var reference = legio.atomicReference(name());
        reference.set("old"); // the session of the member is open
        isolated = EVERYBODY;
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var changes = List.<Future<?>>of(
                    threads.submit(() -> reference.compareAndSet("old", "one")),
                    threads.submit(() -> reference.getAndSet("two")),
                    threads.submit(() -> reference.set("three")));
            var read = threads.submit((Callable<String>) reference::get);
            for (var change : changes) {
                var failure = assertThrows(ExecutionException.class, change::get);
                assertInstanceOf(UnknownOutcomeException.class, failure.getCause());
            }
            var failure = assertThrows(ExecutionException.class, read::get);
            assertInstanceOf(LegioException.class, failure.getCause());
            assertFalse(failure.getCause() instanceof UnknownOutcomeException, "a read changes nothing");
        } finally {
            isolated = NOBODY;
        }
        awaitWholeCluster();
        String after = reference.get();
        assertTrue(List.of("old", "one", "two", "three").contains(after), after);
        assertTrue(reference.compareAndSet(after, "confirmed"));
        assertEquals("confirmed", reference.get());
    }

    @Test
    void theSameViewGoesOnThroughAnotherServerOnceTheFirstIsGone() throws Exception {
        String name = name();
        var gone = HttpApi.local(first, SECURITY, false);
        try (var remote = Nuntius.connect(List.of(uri(gone), uri(secondApi)), OPERATOR)) {
            var reference = remote.atomicReference(name, Codec.INTEGER);
            reference.set(1);
            gone.close();
            assertEquals(1, reference.get());
            assertTrue(reference.compareAndSet(1, 2));
            assertEquals(2, reference.getAndSet(3));
            assertEquals("3", lite.atomicReference(name).get());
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
                        LegioException.class, () -> remote.atomicReference(name).set("never"));
                assertFalse(failure instanceof UnknownOutcomeException, failure.toString());
            } finally {
                isolated = NOBODY;
            }
            awaitWholeCluster();
            assertNull(first.atomicReference(name).get());
        }
    }

    @Test
    void aClientNeedsTheOperatorToken() {
        for (String token : new String[] {null, "not-the-operator"}) {
            try (var stranger = Nuntius.connect(uri(firstApi), token)) {
                var reference = stranger.atomicReference(name());
                for (Runnable call :
                        List.<Runnable>of(reference::get, () -> reference.set("x"), () -> reference.getAndSet("x"))) {
                    var refused = assertThrows(LegioException.class, call::run);
                    assertFalse(refused instanceof UnknownOutcomeException, refused.toString());
                    assertInstanceOf(HttpStatusException.class, refused.getCause());
                }
            }
        }
    }

    /** A server without credentials serves maps on the loopback interface, not the CP structures. */
    @Test
    void anOpenServerRefusesReferences() throws Exception {
        try (var api = HttpApi.local(first);
                var anonymous = Nuntius.connect(uri(api))) {
            var refused = assertThrows(
                    LegioException.class,
                    () -> anonymous.atomicReference(name()).set("x"));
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
            assertThrows(IllegalStateException.class, () -> alone.atomicReference("r"));
            var reference = remote.atomicReference("r");
            assertThrows(IllegalStateException.class, reference::get);
            assertThrows(IllegalStateException.class, () -> reference.set("x"));
        }
    }
}
