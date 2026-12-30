package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.Compute.Answer;
import io.fginc.legio.api.Compute.Destination;
import io.fginc.legio.api.Compute.Target;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioFeed;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.Transport;
import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * What the collections, counters, CP sessions and tasks of {@link Legio} promise, played the same way on
 * a data member, a lite member and the client. An operation added to the common contract gets its test
 * here, once for every mode. Maps have {@link CommonMapContractTest}.
 */
@Timeout(120)
class CommonServicesContractTest {
    /** Every way to obtain a {@link Legio}. */
    enum Mode {
        MEMBER,
        LITE,
        CLIENT,
        CLIENT_WITH_FAILOVER
    }

    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration LONG_ENOUGH = Duration.ofSeconds(20);
    private static final Task WHO = new Task("contract", "example.MemberName");

    /** Sessions and tasks need the operator token. */
    private static final String OPERATOR = "operator-contract-123456";

    private static final HttpSecurity SECURITY = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", OPERATOR));

    /** The port of the member cut off from the others, 0 when the network is whole. */
    private static volatile int isolated;

    private static LegioNode first;
    private static LegioNode second;
    private static LegioNode third;
    private static LegioNode lite;
    private static HttpApi firstApi;
    private static HttpApi secondApi;
    private static Legio client;
    private static Legio failover;

    /** Drops the requests between the isolated member and the others, in both directions. */
    private record Cuttable(Transport real, int self) implements Transport {
        public int port() {
            return real.port();
        }

        public void start(RequestHandler handler) {
            real.start(handler);
        }

        public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
            int cut = isolated;
            return cut != 0 && to.port() != self && (cut == self || cut == to.port())
                    ? CompletableFuture.failedFuture(new ConnectException("cut"))
                    : real.request(to, payload, timeout);
        }

        public void close() {
            real.close();
        }
    }

    private static LegioNode start(String cluster, int[] ports, int index, boolean liteMember) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .port(ports[index])
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + ports[0], "127.0.0.1:" + ports[1])
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .persistIdentity(false)
                .liteMember(liteMember)
                .computeWorker(!liteMember)
                .cpMemberCount(3)
                .service(new Capability("compute", 1))
                .operationTimeout(Duration.ofSeconds(10))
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
        try (var bytes = example.MemberName.class.getResourceAsStream("/example/MemberName.class")) {
            first.applications().deploy(WHO.application(), Map.of(WHO.className(), bytes.readAllBytes()));
        }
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

    private static List<LegioNode> nodes() {
        return List.of(first, second, third, lite);
    }

    private static void awaitWholeCluster() throws Exception {
        await(() -> nodes().stream().allMatch(n -> n.members().size() == 4 && n.isReady()));
        // A CP member sees only the groups it holds.
        await(() -> nodes().stream()
                .anyMatch(n ->
                        n.cp().groups().size() >= 2 && n.cp().groups().stream().allMatch(g -> g.leader() != null)));
    }

    private static URI uri(HttpApi api) {
        return URI.create("http://127.0.0.1:" + api.port());
    }

    @FunctionalInterface
    interface Probe {
        boolean done() throws Exception;
    }

    private static void await(Probe probe) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!probe.done()) {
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

    /** A structure no other test uses. */
    private static String name() {
        return "contract-" + UUID.randomUUID();
    }

    private static <E> LegioFeed.Message<E> next(LegioFeed<E> feed) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < end) {
            var message = feed.poll();
            if (message != null) return message;
        }
        return fail("No message");
    }

    @ParameterizedTest
    @EnumSource
    void aCounterSumsSignedChanges(Mode mode) throws Exception {
        String name = name();
        var counter = legio(mode).counter(name);
        assertEquals(0, counter.get());
        assertEquals(1, counter.incrementAndGet());
        assertEquals(-9, counter.addAndGet(-10));
        assertEquals(-10, counter.decrementAndGet());
        await(() -> third.counter(name).get() == -10);
        third.counter(name).addAndGet(12);
        await(() -> counter.get() == 2);
    }

    @ParameterizedTest
    @EnumSource
    void aCounterAnswersWithItsTotalBeforeOrAfterTheChange(Mode mode) throws Exception {
        var counter = legio(mode).counter(name());
        assertEquals(0, counter.getAndIncrement());
        assertEquals(1, counter.getAndAdd(9));
        assertEquals(10, counter.getAndSubtract(4));
        assertEquals(6, counter.getAndDecrement());
        assertEquals(2, counter.subtractAndGet(3));
        assertEquals(7, counter.subtractAndGet(-5));
        // Past 64 bits, the total wraps around whichever method made it.
        assertEquals(7, counter.getAndAdd(Long.MAX_VALUE));
        assertEquals(Long.MIN_VALUE + 6, counter.getAndSubtract(Long.MIN_VALUE));
        assertEquals(6, counter.get());
    }

    @ParameterizedTest
    @EnumSource
    void aCounterSessionSeesItsOwnChangesAndRestartsWithoutTouchingTheTotal(Mode mode) throws Exception {
        String name = name();
        var session = legio(mode).counter(name).session();
        assertEquals(0, session.get());
        assertEquals(5, session.addAndGet(5));
        assertEquals(5, session.getAndDecrement());
        assertEquals(4, session.get());
        third.counter(name).addAndGet(6);
        await(() -> session.get() == 10);
        session.restart();
        assertEquals(10, session.get());
        assertEquals(9, session.decrementAndGet());
        assertEquals(9, session.session().get());
        // Any thread can go on with it, one operation at a time.
        try (var threads = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var totals = threads.invokeAll(
                    java.util.Collections.nCopies(20, (java.util.concurrent.Callable<Long>) session::incrementAndGet));
            var seen = new java.util.HashSet<Long>();
            for (var total : totals) seen.add(total.get());
            assertEquals(20, seen.size());
        }
        assertEquals(29, session.get());
    }

    /** The client loses the only server that knows its last change: the others say so instead of hiding it. */
    @Test
    void aCounterSessionNeverGoesBackWhenItsClientChangesServer() throws Exception {
        try (var link = new Link(Mode.CLIENT_WITH_FAILOVER)) {
            String name = name();
            var session = link.legio.counter(name).session();
            assertEquals(3, session.addAndGet(3));
            await(() -> second.counter(name).get() == 3);
            isolated = first.localMember().address().port();
            try {
                assertEquals(5, session.addAndGet(2));
                link.own.close();
                var late = assertThrows(StaleReplicaException.class, session::get);
                assertEquals(name, late.counter());
                assertThrows(StaleReplicaException.class, session::incrementAndGet);
                // Nothing was added, and a new session accepts this older copy.
                assertEquals(3, link.legio.counter(name).get());
                assertEquals(4, link.legio.counter(name).session().incrementAndGet());
            } finally {
                isolated = 0;
            }
            awaitWholeCluster();
            await(() -> second.counter(name).get() == 6);
            assertEquals(6, session.get());
            assertEquals(6, first.counter(name).get());
        }
    }

    @ParameterizedTest
    @EnumSource
    void aSetSaysWhetherItChanged(Mode mode) throws Exception {
        String name = name();
        var set = legio(mode).crdtSet(name);
        assertEquals(0, set.size());
        assertFalse(set.contains("a"));
        assertTrue(set.add("b"));
        assertTrue(set.add("a\r\n\u0000東京"));
        assertTrue(set.add(""));
        assertFalse(set.add("b"));
        assertTrue(set.contains("a\r\n\u0000東京"));
        assertTrue(set.contains(""));
        assertFalse(set.contains("a"));
        assertEquals(3, set.size());
        assertEquals(List.of("", "a\r\n\u0000東京", "b"), set.values());
        assertTrue(set.remove("b"));
        assertFalse(set.remove("b"));
        assertEquals(2, set.size());
        await(() -> third.crdtSet(name).size() == 2);
        third.crdtSet(name).add("from another member");
        await(() -> set.contains("from another member"));
    }

    @ParameterizedTest
    @EnumSource
    void aQueueKeepsItsOrderAndItsCapacity(Mode mode) throws Exception {
        String name = name();
        var queue = legio(mode).queue(name, 2);
        assertNull(queue.peek());
        assertNull(queue.poll());
        assertEquals(0, queue.size());
        assertTrue(queue.offer(""));
        assertTrue(queue.offer("a\r\n\u0000東京"));
        assertFalse(queue.offer("one too many"));
        assertEquals(2, queue.size());
        assertEquals("", queue.peek());
        assertEquals("", third.queue(name, 2).poll());
        assertEquals("a\r\n\u0000東京", queue.poll());
        assertNull(queue.poll());
    }

    @ParameterizedTest
    @EnumSource
    void aWaitOnAQueueEndsWithTheElementTheSlotOrTheTimeout(Mode mode) throws Exception {
        String name = name();
        var queue = legio(mode).queue(name, 1);
        var other = third.queue(name, 1);
        long start = System.nanoTime();
        assertNull(queue.poll(Duration.ofMillis(300)));
        assertTrue(queue.offer("a", Duration.ZERO));
        assertFalse(queue.offer("b", Duration.ZERO));
        assertFalse(queue.offer("b", Duration.ofMillis(300)));
        assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(600));

        var room = Thread.startVirtualThread(() -> {
            try {
                Thread.sleep(200);
                assertEquals("a", other.poll());
            } catch (IOException | InterruptedException failure) {
                throw new AssertionError(failure);
            }
        });
        assertTrue(queue.offer("b", LONG_ENOUGH));
        room.join();
        assertEquals("b", other.poll());

        var element = Thread.startVirtualThread(() -> {
            try {
                Thread.sleep(200);
                assertTrue(other.offer("c"));
            } catch (IOException | InterruptedException failure) {
                throw new AssertionError(failure);
            }
        });
        assertEquals("c", queue.poll(LONG_ENOUGH));
        element.join();
        assertEquals(0, queue.size());
    }

    @ParameterizedTest
    @EnumSource
    void anInterruptedWaitThrowsAndKeepsNoClaimOnTheQueue(Mode mode) throws Exception {
        var queue = legio(mode).queue(name(), 1);
        Thread.currentThread().interrupt();
        assertThrows(InterruptedException.class, () -> queue.offer("never sent", Duration.ofMillis(1)));
        assertFalse(Thread.interrupted());
        Thread.currentThread().interrupt();
        assertThrows(InterruptedException.class, () -> queue.poll(Duration.ofMillis(1)));
        assertFalse(Thread.interrupted());
        assertEquals(0, queue.size());
    }

    /** A member withdraws its own wait. A client cannot: the server ends the wait it has received. */
    @ParameterizedTest
    @EnumSource
    void aWaitInterruptedOnTheWayMayStillAddItsElementThroughAServer(Mode mode) throws Exception {
        String name = name();
        var queue = legio(mode).queue(name, 1);
        assertTrue(queue.offer("first"));
        var outcome = new CompletableFuture<Object>();
        var waiting = Thread.startVirtualThread(() -> {
            try {
                outcome.complete(queue.offer("late", LONG_ENOUGH));
            } catch (Exception interrupted) {
                outcome.complete(interrupted);
            }
        });
        Thread.sleep(500);
        waiting.interrupt();
        assertInstanceOf(InterruptedException.class, outcome.get(10, TimeUnit.SECONDS));
        assertEquals("first", third.queue(name, 1).poll());
        if (mode == Mode.MEMBER || mode == Mode.LITE) assertNull(queue.poll(Duration.ofMillis(300)));
        else assertEquals("late", queue.poll(LONG_ENOUGH));
    }

    /** Collects what a listener receives, as text. */
    private static final class Items<E> implements ItemListener<E> {
        final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void onEvent(ItemEvent<E> e) {
            events.add(e.type() + " " + e.value());
        }

        @Override
        public void onLost(long count) {
            events.add("LOST " + count);
        }

        void expect(String... expected) throws InterruptedException {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (events.size() < expected.length && System.nanoTime() < end) Thread.sleep(10);
            assertEquals(List.of(expected), events);
        }
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerOfAQueueSeesWhatEntersAndLeaves(Mode mode) throws Exception {
        String name = name();
        var queue = legio(mode).queue(name, 4);
        var writer = third.queue(name, 4);
        writer.offer("before");
        var values = new Items<String>();
        var types = new Items<String>();
        try (var bare = queue.addItemListener(types, false)) {
            var registration = queue.addItemListener(values, true);
            writer.offer("");
            writer.offer("a\r\n\u0000東京");
            assertEquals("before", queue.poll());
            assertEquals("", writer.poll());
            third.memberQueue(name, 4).offer(42); // not text: reported, not hidden
            writer.offer("");
            values.expect("ADDED ", "ADDED a\r\n\u0000東京", "REMOVED before", "REMOVED ", "LOST 1", "ADDED ");
            types.expect("ADDED null", "ADDED null", "REMOVED null", "REMOVED null", "ADDED null", "ADDED null");
            registration.close();
            registration.close();
            writer.poll();
            await(() -> types.events.size() == 7);
            assertEquals(6, values.events.size(), "a closed listener gets nothing");
        }
        assertThrows(NullPointerException.class, () -> queue.addItemListener(null, true));
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerOfASetSeesWhatAppearsAndDisappears(Mode mode) throws Exception {
        String name = name();
        var set = legio(mode).crdtSet(name);
        var values = new Items<String>();
        var types = new Items<String>();
        try (var bare = set.addItemListener(types, false)) {
            var registration = set.addItemListener(values, true);
            var writer = third.crdtSet(name);
            writer.add("");
            values.expect("ADDED ");
            set.add("");
            set.add("b");
            await(() -> writer.contains("b"));
            writer.remove("b");
            values.expect("ADDED ", "ADDED b", "REMOVED b");
            types.expect("ADDED null", "ADDED null", "REMOVED null");
            registration.close();
            registration.close();
            writer.add("c");
            await(() -> types.events.size() == 4);
            assertEquals(3, values.events.size(), "a closed listener gets nothing");
        }
        assertThrows(NullPointerException.class, () -> set.addItemListener(null, true));
    }

    @ParameterizedTest
    @EnumSource
    @SuppressWarnings("try") // the resources are only closed
    void aListenerOfElementsReadsThemWithTheCodec(Mode mode) throws Exception {
        String name = name();
        var queue = legio(mode).queue(name, 8, Codec.INTEGER);
        var set = legio(mode).crdtSet(name, Codec.INTEGER);
        var queued = new Items<Integer>();
        var held = new Items<Integer>();
        try (var a = queue.addItemListener(queued, true);
                var b = set.addItemListener(held, true)) {
            queue.offer(1);
            third.queue(name, 8).offer("not a number");
            queue.offer(3);
            queued.expect("ADDED 1", "LOST 1", "ADDED 3");
            set.add(1);
            held.expect("ADDED 1");
            third.crdtSet(name).add("not a number");
            held.expect("ADDED 1", "LOST 1");
        }
    }

    @ParameterizedTest
    @EnumSource
    void aTopicGoesOnFromACursorAndReportsTheGap(Mode mode) throws Exception {
        String name = name();
        var topic = legio(mode).topic(name, 2);
        topic.publish("one");
        long cursor;
        try (var feed = topic.subscribe()) {
            var message = next(feed);
            assertEquals(Services.Kind.MESSAGE, message.kind());
            assertEquals("one", message.value());
            cursor = message.cursor();
            third.topic(name, 2).publish("");
            assertEquals("", next(feed).value());
        }
        for (String text : List.of("three", "four", "five")) topic.publish(text);
        try (var feed = topic.subscribe(cursor)) {
            var gap = next(feed);
            assertEquals(Services.Kind.LOST, gap.kind());
            assertNull(gap.value());
            assertEquals(2, gap.count());
            assertEquals("four", next(feed).value());
            assertEquals("five", next(feed).value());
        }
    }

    /** Keeps what a listener receives, as {@code sequence:value} or {@code lost cursor:count}. */
    private static class Recorder<E> implements TopicListener<E> {
        final BlockingQueue<String> calls = new LinkedBlockingQueue<>();

        @Override
        public void onMessage(TopicMessage<E> message) {
            calls.add(message.sequence() + ":" + message.value());
        }

        @Override
        public void onLost(long cursor, long count) {
            calls.add("lost " + cursor + ":" + count);
        }

        @Override
        public void onEnd(LegioException cause) {
            calls.add("end " + cause);
        }

        String next() throws InterruptedException {
            return calls.poll(30, TimeUnit.SECONDS);
        }

        List<String> next(int count) throws InterruptedException {
            var next = new ArrayList<String>();
            for (int i = 0; i < count; i++) next.add(next());
            return next;
        }
    }

    @ParameterizedTest
    @EnumSource
    void aListenerReceivesTheMessagesInOrderUntilItIsClosed(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            String name = name();
            var topic = link.legio.topic(name, 64);
            topic.publish("one");
            topic.publish("two");
            var all = new Recorder<String>();
            var rest = new Recorder<String>();
            try (var _ = topic.addMessageListener(1, rest)) {
                var registration = topic.addMessageListener(all);
                third.topic(name, 64).publish("");
                assertEquals(List.of("0:one", "1:two", "2:"), all.next(3));
                assertEquals(List.of("1:two", "2:"), rest.next(2));
                registration.close();
                registration.close();
                topic.publishAll(List.of("four", "five"));
                assertEquals(List.of("3:four", "4:five"), rest.next(2));
                assertNull(all.calls.poll(200, TimeUnit.MILLISECONDS));
            }
            // The position of a message is where another listener goes on.
            try (var _ = topic.addMessageListener(new TopicMessage<>(3, "four").cursor(), all)) {
                assertEquals("4:five", all.next());
            }
            assertThrows(IllegalArgumentException.class, () -> topic.addMessageListener(-2, all));
            assertThrows(NullPointerException.class, () -> topic.addMessageListener(null));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> link.legio.topic(name, 63).addMessageListener(all));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aBatchIsPublishedInOneOperation(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            var topic = link.legio.topic(name(), 128);
            assertEquals(0, topic.publishAll(List.of()));
            assertEquals(0, topic.publishAll(List.of("a", "", "é\n")));
            assertEquals(3, topic.publish("d"));
            assertEquals(4, topic.publishAll(List.of()));
            assertEquals(4, topic.publishAllAsync(Collections.nCopies(64, "x")).get(30, TimeUnit.SECONDS));
            var tooMany = Collections.nCopies(65, "x");
            assertThrows(IllegalArgumentException.class, () -> topic.publishAll(tooMany));
            assertThrows(IllegalArgumentException.class, () -> topic.publishAllAsync(tooMany));
            assertThrows(IllegalArgumentException.class, () -> topic.publishAll(List.of("ok", "\ud800")));
            assertThrows(IllegalArgumentException.class, () -> topic.publishAsync("\ud800"));
            assertThrows(NullPointerException.class, () -> topic.publishAsync(null));
            assertEquals(68, topic.publish("nothing refused was published"));
            var received = new Recorder<String>();
            try (var _ = topic.addMessageListener(received)) {
                assertEquals(List.of("0:a", "1:", "2:é\n", "3:d", "4:x"), received.next(5));
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void publicationsWithoutWaitingKeepTheOrderOfTheCalls(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            String name = name();
            var topic = link.legio.topic(name, 1024, Codec.INTEGER);
            var sent = new ArrayList<CompletableFuture<Long>>();
            for (int i = 0; i < 100; i++) sent.add(topic.publishAsync(i));
            sent.add(topic.publishAllAsync(List.of(100, 101)));
            sent.add(topic.publishAsync(102));
            for (int i = 0; i <= 100; i++) assertEquals(i, sent.get(i).get(30, TimeUnit.SECONDS));
            assertEquals(102, sent.getLast().get(30, TimeUnit.SECONDS));
            var received = new Recorder<Integer>();
            try (var _ = topic.addMessageListener(received)) {
                for (int i = 0; i <= 102; i++) assertEquals(i + ":" + i, received.next());
            }
            // What follows a publication may take its time: the next ones leave.
            var gate = new CountDownLatch(1);
            try {
                // A publication that is over too soon runs what follows on this thread: take the next one.
                var caller = Thread.currentThread();
                int next = 103;
                CompletableFuture<Void> slow;
                do {
                    slow = topic.publishAsync(next++).thenAccept(sequence -> {
                        if (Thread.currentThread() != caller) awaitGate(gate);
                    });
                } while (slow.isDone() && next < 500);
                assertEquals(next, topic.publishAsync(next).get(30, TimeUnit.SECONDS));
                assertFalse(slow.isDone());
            } finally {
                gate.countDown();
            }
        }
    }

    private static void awaitGate(CountDownLatch gate) {
        try {
            assertTrue(gate.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @ParameterizedTest
    @EnumSource
    void aSlowListenerCountsWhatItMissedAndDelaysNobody(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            var topic = link.legio.topic(name(), 2);
            var gate = new CountDownLatch(1);
            var reached = new CountDownLatch(1);
            var slow = new Recorder<String>() {
                @Override
                public void onMessage(TopicMessage<String> message) {
                    super.onMessage(message);
                    reached.countDown();
                    awaitGate(gate);
                }
            };
            var quick = new Recorder<String>();
            try (var _ = topic.addMessageListener(slow);
                    var _ = topic.addMessageListener(quick)) {
                topic.publish("first");
                assertTrue(reached.await(30, TimeUnit.SECONDS));
                // Its callback is blocked: the topic accepts messages and the other listener receives them.
                assertEquals("0:first", quick.next());
                topic.publish("second");
                assertEquals("1:second", quick.next());
                // Only the last two of each batch are kept.
                for (int i = 0; i < 3; i++) topic.publishAll(Collections.nCopies(64, "x"));
                gate.countDown();
                for (var received : List.of(slow, quick)) {
                    long next = received == slow ? 0 : 2;
                    long lost = 0;
                    while (next < 194) {
                        String call = received.next();
                        assertNotNull(call, "after " + next);
                        if (call.startsWith("lost ")) {
                            String[] gap = call.substring(5).split(":");
                            lost += Long.parseLong(gap[1]);
                            assertEquals(next + Long.parseLong(gap[1]), Long.parseLong(gap[0]));
                            next = Long.parseLong(gap[0]);
                        } else assertEquals(next++, Long.parseLong(call.split(":")[0]));
                    }
                    assertTrue(lost >= 186, "lost " + lost);
                }
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void aFailedCallbackOrAnUnreadableMessageStopsNothing(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            String name = name();
            var received = new Recorder<Integer>() {
                @Override
                public void onMessage(TopicMessage<Integer> message) {
                    super.onMessage(message);
                    if (message.value() == 1) throw new IllegalStateException("expected by the test");
                }

                @Override
                public void onLost(long cursor, long count) {
                    super.onLost(cursor, count);
                    throw new AssertionError("expected by the test");
                }
            };
            try (var _ = link.legio.topic(name, 8, Codec.INTEGER).addMessageListener(received)) {
                third.topic(name, 8).publishAll(List.of("1", "two", "3"));
                // Published by a member, not a text at all.
                third.memberTopic(name, 8).publish(4L);
                third.topic(name, 8).publish("5");
                assertEquals(List.of("0:1", "lost 2:1", "2:3", "lost 4:1", "4:5"), received.next(5));
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void aListenerClosesItself(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            var topic = link.legio.topic(name(), 8);
            var registration = new CompletableFuture<Registration>();
            var received = new Recorder<String>() {
                @Override
                public void onMessage(TopicMessage<String> message) {
                    registration.join().close();
                    assertFalse(Thread.currentThread().isInterrupted());
                    super.onMessage(message);
                }
            };
            registration.complete(topic.addMessageListener(received));
            topic.publishAll(List.of("a", "b"));
            assertEquals("0:a", received.next());
            assertNull(received.calls.poll(200, TimeUnit.MILLISECONDS));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aListenerGoesOnAfterAReconnection(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            String name = name();
            var topic = link.legio.topic(name, 8);
            var received = new Recorder<String>();
            try (var _ = topic.addMessageListener(received)) {
                topic.publish("before");
                assertEquals("0:before", received.next());
                var writer = mode == Mode.MEMBER || mode == Mode.LITE ? second : link.legio;

                link.loseAndRecover();

                writer.topic(name, 8).publish("after");
                assertEquals("1:after", received.next());
                // Twelve messages in a topic of eight: four are gone before anybody reads them.
                writer.topic(name, 8).publishAll(Collections.nCopies(12, "x"));
                assertEquals("lost 6:4", received.next());
                assertEquals("6:x", received.next());
            }
        }
    }

    @ParameterizedTest
    @EnumSource
    void codecsGiveTheSameElementsInEveryMode(Mode mode) throws Exception {
        String name = name();
        var queue = legio(mode).queue(name, 2, Codec.LONG);
        assertTrue(queue.offer(Long.MIN_VALUE));
        assertTrue(queue.offer(7L, Duration.ofSeconds(1)));
        assertFalse(queue.offer(8L));
        assertEquals(Long.toString(Long.MIN_VALUE), third.queue(name, 2).peek());
        assertEquals(Long.MIN_VALUE, queue.peek());
        assertEquals(Long.MIN_VALUE, queue.poll());
        assertEquals(7L, queue.poll(Duration.ofSeconds(1)));
        assertNull(queue.poll());
        assertEquals(0, legio(mode).queue(name(), Codec.LONG).size());

        var set = legio(mode).crdtSet(name, Codec.INTEGER);
        assertTrue(set.add(-7));
        assertTrue(set.add(10));
        assertTrue(set.contains(-7));
        assertEquals(2, set.size());
        assertEquals(List.of(-7, 10), set.values());
        assertTrue(set.remove(-7));
        assertEquals(List.of("10"), legio(mode).crdtSet(name).values());
        // A text the codec would not write is reported, never handed over as another element.
        assertTrue(legio(mode).crdtSet(name).add("+10"));
        assertThrows(IllegalArgumentException.class, set::values);

        var topic = legio(mode).topic(name, 2, Codec.UUID_TEXT);
        var id = UUID.randomUUID();
        topic.publish(id);
        for (int i = 0; i < 2; i++) topic.publish(new UUID(0, i));
        try (var feed = topic.subscribe()) {
            assertEquals(new UUID(0, 0), next(feed).value());
        }
        try (var feed = topic.subscribe(0)) {
            assertEquals(Services.Kind.LOST, next(feed).kind());
        }
    }

    @ParameterizedTest
    @EnumSource
    void invalidArgumentsNeverReachAStructure(Mode mode) throws Exception {
        var legio = legio(mode);
        for (String invalid : List.of("", " ", ".", "..", "a\nb", "__legio.files")) {
            assertThrows(IllegalArgumentException.class, () -> legio.counter(invalid), invalid);
            assertThrows(IllegalArgumentException.class, () -> legio.crdtSet(invalid), invalid);
            assertThrows(IllegalArgumentException.class, () -> legio.queue(invalid, 1), invalid);
            assertThrows(IllegalArgumentException.class, () -> legio.topic(invalid, 1), invalid);
        }
        assertThrows(IllegalArgumentException.class, () -> legio.queue(name(), 0));
        assertThrows(IllegalArgumentException.class, () -> legio.topic(name(), 0));
        assertThrows(NullPointerException.class, () -> legio.queue(name(), 1, null));
        var queue = legio.queue(name(), 1);
        for (Duration invalid :
                List.of(Duration.ofNanos(-1), Duration.ofMinutes(5).plusNanos(1))) {
            assertThrows(IllegalArgumentException.class, () -> queue.poll(invalid));
            assertThrows(IllegalArgumentException.class, () -> queue.offer("v", invalid));
        }
        assertThrows(IllegalArgumentException.class, () -> queue.offer("\ud800"));
        assertThrows(IllegalArgumentException.class, () -> queue.offer("\ud800", Duration.ZERO));
        assertThrows(NullPointerException.class, () -> queue.offer(null, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> queue.offer("v", null));
        assertEquals(0, queue.size());
        var set = legio.crdtSet(name());
        assertThrows(IllegalArgumentException.class, () -> set.contains("\ud800"));
        assertThrows(NullPointerException.class, () -> set.contains(null));
        assertThrows(IllegalArgumentException.class, () -> legio.openSession(Duration.ofMillis(999)));
        assertThrows(IllegalArgumentException.class, () -> legio.openSession(Duration.ofSeconds(301)));
    }

    @ParameterizedTest
    @EnumSource
    void aSessionOwnsItsLocksAndPermits(Mode mode) throws Exception {
        String lock = name(), seats = name(), count = name();
        long fence;
        try (var mine = legio(mode).openSession(LEASE);
                var other = third.openSession(LEASE)) {
            fence = mine.tryLock(lock, Duration.ofSeconds(5));
            assertTrue(fence > 0);
            assertEquals(fence, mine.tryLock(lock, Duration.ZERO));
            mine.unlock(lock);
            assertTrue(mine.isLocked(lock));
            assertEquals(0, other.tryLock(lock, Duration.ofMillis(100)));

            assertTrue(mine.initSemaphore(seats, 2));
            assertFalse(other.initSemaphore(seats, 5));
            assertTrue(mine.tryAcquire(seats, 2, Duration.ZERO));
            assertFalse(other.tryAcquire(seats, 1, Duration.ofMillis(100)));
            mine.release(seats, 1);
            assertEquals(1, other.availablePermits(seats));

            assertEquals(5, mine.addAndGet(count, 5));
            assertEquals(5, other.getAndAdd(count, 2));
            assertTrue(mine.compareAndSet(count, 7, 9));
            assertFalse(mine.compareAndSet(count, 7, 10));
            mine.set(count, 11);
            assertEquals(11, other.get(count));
            mine.renew();
        }
        try (var next = third.openSession(LEASE)) {
            assertTrue(next.tryLock(lock, LONG_ENOUGH.minusSeconds(1)) > fence);
            assertEquals(2, next.availablePermits(seats));
        }
        var closed = legio(mode).openSession(LEASE);
        closed.close();
        assertThrows(Coordination.Lost.class, closed::renew);
    }

    @ParameterizedTest
    @EnumSource
    @Timeout(60)
    void aSessionRefusesANameTooLongForACommand(Mode mode) throws Exception {
        String tooLong = "x".repeat(65_536);
        try (var session = legio(mode).openSession(LEASE)) {
            assertThrows(Exception.class, () -> session.tryLock(tooLong, Duration.ZERO));
            assertThrows(Exception.class, () -> session.initSemaphore(tooLong, 1));
            assertThrows(Exception.class, () -> session.addAndGet(tooLong, 1));
            assertEquals(1, session.addAndGet(name(), 1), "the session goes on");
        }
    }

    @ParameterizedTest
    @EnumSource
    void aTypedSessionMapSharesItsEntriesWithTheText(Mode mode) throws Exception {
        String name = name(), journal = name();
        try (var session = legio(mode).openSession(LEASE);
                var other = third.openSession(LEASE)) {
            var accounts = session.map(name, Codec.INTEGER, Codec.LONG);
            assertNull(accounts.get(1));
            assertNull(accounts.put(1, 100L));
            assertEquals("100", other.mapGet(name, "1"));
            assertEquals(100L, accounts.put(1, 90L));
            assertTrue(accounts.compareAndSet(2, null, 10L));
            assertFalse(accounts.compareAndSet(2, null, 11L));
            assertEquals(List.of(1, 2), accounts.keys());
            assertEquals(2, accounts.size());
            var entries = session.map(journal, Codec.TEXT, Codec.TEXT);
            var move = List.of(
                    accounts.update(1, 90L, 80L), accounts.update(2, 10L, null), entries.update("1", null, "10"));
            assertTrue(session.transact(move));
            assertFalse(session.transact(move));
            assertEquals(80L, accounts.get(1));
            assertNull(accounts.get(2));
            assertEquals("10", other.mapGet(journal, "1"));
            assertEquals(80L, accounts.remove(1));
            assertNull(other.mapPut(name, "+1", "1"));
            assertThrows(IllegalArgumentException.class, accounts::keys);
            assertThrows(NullPointerException.class, () -> accounts.put(1, null));
            assertThrows(IllegalArgumentException.class, () -> session.map("__legio.files", Codec.TEXT, Codec.TEXT));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aSessionChangesTheNumberOfPermits(Mode mode) throws Exception {
        String seats = name();
        try (var mine = legio(mode).openSession(LEASE);
                var other = third.openSession(LEASE)) {
            assertRefused(mode, () -> mine.increasePermits(seats, 1));
            assertRefused(mode, () -> mine.reducePermits(seats, 0));
            assertEquals(0, mine.drainPermits(seats));

            assertTrue(mine.initSemaphore(seats, 2));
            assertTrue(mine.tryAcquire(seats, Duration.ZERO));
            var waiting = CompletableFuture.supplyAsync(() -> acquired(other, seats, 2));
            // One permit is free: drained while nobody waits, kept for the demand of the other once it does.
            await(() -> {
                int drained = mine.drainPermits(seats);
                if (drained > 0) mine.release(seats, drained);
                return drained == 0;
            });
            assertEquals(1, mine.availablePermits(seats));
            mine.increasePermits(seats, 1);
            assertTrue(waiting.get(LONG_ENOUGH.toSeconds(), TimeUnit.SECONDS));
            assertEquals(0, mine.availablePermits(seats));

            mine.reducePermits(seats, 2);
            assertEquals(-2, mine.availablePermits(seats));
            assertFalse(mine.tryAcquire(seats, Duration.ZERO));
            other.release(seats, 2);
            assertEquals(0, mine.availablePermits(seats));
            mine.release(seats);
            assertEquals(1, mine.availablePermits(seats));

            assertRefused(mode, () -> mine.reducePermits(seats, 2));
            assertRefused(mode, () -> mine.increasePermits(seats, Integer.MAX_VALUE));
            assertThrows(IllegalArgumentException.class, () -> mine.increasePermits(seats, -1));
            assertThrows(IllegalArgumentException.class, () -> mine.reducePermits(seats, -1));
            assertEquals(1, mine.availablePermits(seats));

            mine.increasePermits(seats, 4);
            assertEquals(5, mine.drainPermits(seats));
            assertEquals(0, other.availablePermits(seats));
            mine.release(seats);
            assertEquals(1, other.availablePermits(seats));
        }
        try (var next = third.openSession(LEASE)) {
            assertEquals(5, next.availablePermits(seats));
        }
    }

    /** The semaphore refuses the change: its exception on a member, status 409 through a server. */
    private static void assertRefused(Mode mode, org.junit.jupiter.api.function.Executable change) {
        if (mode == Mode.MEMBER || mode == Mode.LITE) assertThrows(IllegalStateException.class, change);
        else assertEquals(409, assertThrows(HttpStatusException.class, change).statusCode());
    }

    private static boolean acquired(Coordination session, String name, int permits) {
        try {
            return session.tryAcquire(name, permits, LONG_ENOUGH);
        } catch (IOException | InterruptedException failure) {
            throw new IllegalStateException(failure);
        }
    }

    @ParameterizedTest
    @EnumSource
    void aSessionMapCreatesSetsAndDeletesWithoutReadingFirst(Mode mode) throws Exception {
        String name = name();
        try (var session = legio(mode).openSession(LEASE);
                var other = third.openSession(LEASE)) {
            var settings = session.map(name, Codec.TEXT, Codec.INTEGER);
            assertNull(settings.putIfAbsent("clé", 1));
            assertEquals(1, settings.putIfAbsent("clé", 2));
            assertEquals("1", other.mapPutIfAbsent(name, "clé", "3"));
            assertEquals("1", other.mapGet(name, "clé"));
            settings.set("clé", 4);
            settings.set("new", 5);
            assertEquals(4, settings.get("clé"));
            assertEquals("5", other.mapGet(name, "new"));
            settings.delete("clé");
            settings.delete("clé");
            assertNull(other.mapPutIfAbsent(name, "clé", "6"));
            assertEquals(6, settings.putIfAbsent("clé", 7));

            var change = List.of(settings.update("clé", 6, 8));
            session.mapSet(name, "clé", "");
            assertFalse(session.transact(change), "the key changed since");
            assertEquals("", session.mapPutIfAbsent(name, "clé", "x"));
            session.mapDelete(name, "clé");
            assertEquals(List.of("new"), session.mapKeys(name));

            assertThrows(NullPointerException.class, () -> settings.putIfAbsent("k", null));
            assertThrows(NullPointerException.class, () -> settings.set("k", null));
            assertThrows(IllegalArgumentException.class, () -> settings.delete(""));

            // Java objects of a member: set and delete replace them unread, the others refuse to read them.
            third.cp().<String, Object>map(name).put("object", 12L);
            if (mode == Mode.MEMBER || mode == Mode.LITE)
                assertThrows(ClassCastException.class, () -> settings.putIfAbsent("object", 1));
            else {
                var refused = assertThrows(
                        HttpStatusException.class, () -> settings.putIfAbsent("object", 1));
                assertEquals(409, refused.statusCode());
            }
            assertEquals(12L, third.cp().map(name).get("object"));
            settings.set("object", 13);
            assertEquals(13, settings.get("object"));
        }
        assertTrue(legio(mode).capabilities().contains(Capabilities.CP_MAP_WRITES));
    }

    /** Callers of every kind compete for the same keys: one creates each, the others get its value. */
    @Test
    void membersAndClientsAgreeOnTheCreatorOfAKey() throws Exception {
        String name = name();
        int keys = 25;
        List<CompletableFuture<List<String>>> found = new ArrayList<>();
        for (Mode mode : Mode.values()) {
            found.add(CompletableFuture.supplyAsync(() -> {
                try (var session = legio(mode).openSession(LEASE)) {
                    List<String> creators = new ArrayList<>();
                    for (int k = 0; k < keys; k++) {
                        String present = session.mapPutIfAbsent(name, "k" + k, mode.name());
                        creators.add(present == null ? mode.name() : present);
                    }
                    return creators;
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }));
        }
        var first = found.getFirst().get(LONG_ENOUGH.toSeconds(), TimeUnit.SECONDS);
        for (var other : found) assertEquals(first, other.get(LONG_ENOUGH.toSeconds(), TimeUnit.SECONDS));
        try (var session = third.openSession(LEASE)) {
            for (int k = 0; k < keys; k++) assertEquals(first.get(k), session.mapGet(name, "k" + k));
        }
    }

    @ParameterizedTest
    @EnumSource
    void aTaskAnswersWithTheMemberThatRanIt(Mode mode) throws Exception {
        var compute = legio(mode).compute();
        var members =
                Stream.of(first, second, third).map(n -> n.localMember().uuid()).toList();
        assertTrue(members.contains(run(legio(mode))));
        // Each member announces its workers a little after it joins.
        await(() -> compute.execute(WHO, new Destination(Target.ALL, null, null, null)).stream()
                .map(Answer::value)
                .toList()
                .containsAll(members));
        assertEquals(
                List.of(new Answer(members.get(1), members.get(1))),
                compute.execute(WHO, new Destination(Target.MEMBER, members.get(1), null, null)));
        assertEquals(
                1,
                compute.execute(WHO, new Destination(Target.KEY, null, name(), "k"))
                        .size());
        String job = name();
        compute.submit(job, WHO);
        await(() -> compute.job(job).state().equals("SUCCEEDED"));
        assertTrue(members.contains(compute.result(job).value()));
        assertEquals(compute.result(job), third.compute().result(job));
        assertTrue(compute.removeJob(job));
        assertNull(compute.job(job));
    }

    private static String run(Legio legio) throws Exception {
        var answers = legio.compute().execute(WHO, new Destination(Target.ANY, null, null, null));
        assertEquals(1, answers.size());
        return answers.getFirst().value();
    }

    /**
     * Every mode loses its way to the cluster, then finds it again: a member is cut off until the others
     * exclude it, a client loses its server, which restarts or gives way to another one.
     */
    @ParameterizedTest
    @EnumSource
    void theSameViewsWorkAfterAReconnection(Mode mode) throws Exception {
        try (var link = new Link(mode)) {
            String name = name();
            var queue = link.legio.queue(name, 2);
            var set = link.legio.crdtSet(name, Codec.INTEGER);
            var counter = link.legio.counter(name);
            var visits = link.legio.counter(name + "-visits").session();
            visits.addAndGet(8);
            var topic = link.legio.topic(name, 8);
            queue.offer("a");
            queue.offer("b");
            set.add(1);
            counter.addAndGet(3);
            topic.publish("before");
            await(() -> second.counter(name).get() == 3 && second.crdtSet(name).contains("1"));
            await(() -> second.counter(name + "-visits").get() == 8);
            var session = link.legio.openSession(Duration.ofSeconds(2));
            long fence = session.tryLock(name, Duration.ofSeconds(1));
            assertTrue(fence > 0);
            session.map(name, Codec.TEXT, Codec.LONG).put("balance", 12L);
            var feed = topic.subscribe();
            long cursor = next(feed).cursor();

            link.loseAndRecover();

            assertEquals("a", queue.poll(LONG_ENOUGH));
            assertTrue(queue.offer("c", LONG_ENOUGH));
            assertFalse(queue.offer("d", Duration.ofMillis(50)));
            assertEquals("b", queue.poll());
            assertEquals("c", queue.poll());
            assertEquals(0, queue.size());
            assertTrue(set.contains(1));
            assertTrue(set.add(2));
            assertEquals(List.of(1, 2), set.values());
            assertEquals(4, counter.incrementAndGet());
            assertEquals(8, visits.getAndIncrement());
            assertEquals(9, visits.get());
            topic.publish("after");
            // A feed stays with its server: when that one is gone, open another feed at the cursor.
            if (mode != Mode.CLIENT_WITH_FAILOVER)
                assertEquals("after", next(feed).value());
            feed.close();
            try (var resumed = topic.subscribe(cursor)) {
                assertEquals("after", next(resumed).value());
            }
            // So does a session, whose lease ended meanwhile. Its locks are free, the CP data stays.
            if (mode == Mode.CLIENT_WITH_FAILOVER) assertThrows(IOException.class, session::renew);
            else assertThrows(Coordination.Lost.class, session::renew);
            try (var again = link.legio.openSession(LEASE)) {
                assertTrue(again.tryLock(name, LONG_ENOUGH.minusSeconds(1)) > fence);
                assertEquals(12L, again.map(name, Codec.TEXT, Codec.LONG).get("balance"));
            }
            assertNotNull(run(link.legio));
        }
    }

    /**
     * The connection of one mode, and the way to break it. A client gets a server of its own, whose limit of
     * event streams it shares with no other test.
     */
    private static final class Link implements AutoCloseable {
        private final Mode mode;
        final Legio legio;
        private HttpApi own;

        Link(Mode mode) throws Exception {
            this.mode = mode;
            legio = switch (mode) {
                case MEMBER, LITE -> legio(mode);
                case CLIENT -> {
                    own = HttpApi.local(first, SECURITY, false);
                    yield Nuntius.connect(uri(own), OPERATOR);
                }
                case CLIENT_WITH_FAILOVER -> {
                    own = HttpApi.local(first, SECURITY, false);
                    yield Nuntius.connect(List.of(uri(own), uri(secondApi)), OPERATOR);
                }
            };
        }

        void loseAndRecover() throws Exception {
            switch (mode) {
                case MEMBER, LITE -> {
                    var node = (LegioNode) legio;
                    isolated = node.localMember().address().port();
                    try {
                        await(() -> nodes().stream()
                                .filter(n -> n != node)
                                .allMatch(n -> n.members().size() == 3));
                        // Longer than the lease of the session under test.
                        Thread.sleep(2500);
                    } finally {
                        isolated = 0;
                    }
                    awaitWholeCluster();
                }
                case CLIENT -> {
                    int port = own.port();
                    own.close();
                    assertThrows(
                            IOException.class, () -> legio.queue("unreachable").size());
                    own = HttpApi.start(first, port, false, false, SECURITY, null);
                }
                case CLIENT_WITH_FAILOVER -> own.close();
            }
        }

        @Override
        public void close() {
            if (own == null) return;
            legio.close();
            own.close();
        }
    }
}
