package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.TcpStats;
import io.fginc.legio.TestCertificates;
import io.fginc.legio.TestPorts;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.TransportFactory;
import io.fginc.legio.spi.TransportSecurity;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.NoRouteToHostException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TcpTransportTest {

    /** RFC 5737 documentation range: routed nowhere, so a connection attempt hangs until its timeout. */
    private static final Address SILENT_HOST = new Address("192.0.2.1", 5701);

    private static final Duration TIMEOUT = Duration.ofSeconds(1);

    private final List<TcpTransport> transports = new ArrayList<>();

    @AfterEach
    void close() {
        transports.forEach(TcpTransport::close);
    }

    @Test
    void requestToASilentHostNeverBlocksTheCaller() {
        TcpTransport transport = open();
        long start = System.nanoTime();
        List<CompletableFuture<byte[]>> pending = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            pending.add(transport.request(SILENT_HOST, new byte[] {1}, TIMEOUT));
        }
        long returnedAfterMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(returnedAfterMillis < 200, "request() blocked the caller for " + returnedAfterMillis + " ms");

        for (CompletableFuture<byte[]> f : pending) {
            assertThrows(ExecutionException.class, () -> f.get(3, TimeUnit.SECONDS));
        }
        assertEquals(new TcpStats(0, 0, 0, 0, 0), transport.stats());
        long failedAfterMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(failedAfterMillis < 2500, "requests failed only after " + failedAfterMillis + " ms");
    }

    @Test
    void requestReachesTheHandlerAndReturnsItsResponse() throws Exception {
        TcpTransport server = open();
        server.start(request -> new byte[] {(byte) (request[0] + 1)});
        TcpTransport client = open();
        byte[] response = client.request(new Address("127.0.0.1", server.port()), new byte[] {41}, TIMEOUT)
                .get(3, TimeUnit.SECONDS);
        assertArrayEquals(new byte[] {42}, response);
        var stats = awaitResponses(client, 1);
        assertEquals(0, stats.queuedBytes());
        assertEquals(0, stats.stalledWriteClosures());
        assertEquals(0, stats.reconnects());
        assertTrue(stats.requestNanos() > 0);
        assertEquals(new TcpStats(0, 0, 0, 0, 0), server.stats());
    }

    // A caller can wake up before the reader has accounted for the completed response.
    private static TcpStats awaitResponses(TcpTransport transport, long count) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        TcpStats stats = transport.stats();
        while (stats.responses() < count && System.nanoTime() < deadline) {
            Thread.sleep(1);
            stats = transport.stats();
        }
        assertEquals(count, stats.responses());
        return stats;
    }

    @Test
    void aRenewedLinkLosesNoRequestAndIsNotAReconnection() throws Exception {
        TransportSecurity security =
                new TransportSecurity(TestCertificates.get().tls().sslContext(), false, null);
        TcpTransport server = new TcpTransport("127.0.0.1", 0, false, TIMEOUT, security);
        TcpTransport client = new TcpTransport("127.0.0.1", 0, false, TIMEOUT, security);
        transports.add(server);
        transports.add(client);
        java.util.concurrent.atomic.AtomicLong served = new java.util.concurrent.atomic.AtomicLong();
        server.start(request -> {
            served.incrementAndGet();
            return request;
        });
        client.start(request -> request);
        Address to = new Address("127.0.0.1", server.port());
        java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicLong answered = new java.util.concurrent.atomic.AtomicLong();
        List<CompletableFuture<Void>> callers = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            byte[] payload = {(byte) i};
            callers.add(CompletableFuture.runAsync(
                    () -> {
                        while (!stop.get()) {
                            assertArrayEquals(
                                    payload,
                                    client.request(to, payload, Duration.ofSeconds(10))
                                            .join());
                            answered.incrementAndGet();
                        }
                    },
                    task -> Thread.ofPlatform().start(task)));
        }
        awaitThat(() -> answered.get() > 100);
        for (int i = 0; i < 200; i++) {
            client.renewLinks(System.nanoTime());
        }
        stop.set(true);
        for (CompletableFuture<Void> caller : callers) caller.get(20, TimeUnit.SECONDS);
        assertEquals(answered.get(), served.get(), "each request served exactly once");
        assertEquals(0, client.stats().reconnects());
        assertTrue(client.linkStats(to).connection() > 190, "" + client.linkStats(to));
        awaitThat(() -> client.openConnections() == 1 && server.openConnections() == 1);
    }

    @Test
    void aRenewedLinkStaysOpenUntilItsRequestsAreAnswered() throws Exception {
        CountDownLatch arrived = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TcpTransport server = open();
        server.start(request -> {
            if (request[0] == 1) {
                arrived.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            return request;
        });
        TcpTransport client = open();
        Address to = new Address("127.0.0.1", server.port());
        CompletableFuture<byte[]> slow = client.request(to, new byte[] {1}, Duration.ofSeconds(20));
        assertTrue(arrived.await(5, TimeUnit.SECONDS));
        long former = client.linkStats(to).connection();
        client.renewLinks(System.nanoTime());
        assertTrue(client.linkStats(to).connection() > former);
        client.request(to, new byte[] {2}, TIMEOUT).get(3, TimeUnit.SECONDS);
        assertEquals(2, client.openConnections());
        assertFalse(slow.isDone());
        release.countDown();
        assertArrayEquals(new byte[] {1}, slow.get(5, TimeUnit.SECONDS));
        awaitThat(() -> client.openConnections() == 1);

        // A recent link stays.
        long recent = client.linkStats(to).connection();
        client.renewLinks(System.nanoTime() - TimeUnit.HOURS.toNanos(1));
        assertEquals(recent, client.linkStats(to).connection());
    }

    /**
     * A member leaves while it serves a request: the answer still arrives, a request that comes too
     * late is certainly not sent, and nothing waits for the grace period.
     */
    @Test
    void aDrainedTransportAnswersWhatItReceivedAndRefusesTheRest() throws Exception {
        TcpTransport leaver = open();
        TcpTransport peer = open();
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        leaver.start(request -> {
            received.countDown();
            await(go);
            return request;
        });
        Address to = new Address("127.0.0.1", leaver.port());
        CompletableFuture<byte[]> answer = peer.request(to, new byte[] {7}, Duration.ofSeconds(20));
        await(received);
        leaver.stopAccepting();
        peer.release(to);
        ExecutionException late = assertThrows(
                ExecutionException.class,
                () -> peer.request(to, new byte[] {8}, TIMEOUT).get(10, TimeUnit.SECONDS));
        assertInstanceOf(ConnectException.class, late.getCause());

        CompletableFuture<Void> left = CompletableFuture.runAsync(() -> {
            leaver.drain(Duration.ofSeconds(20));
            leaver.close();
        });
        assertThrows(TimeoutException.class, () -> left.get(200, TimeUnit.MILLISECONDS));
        go.countDown();
        assertArrayEquals(new byte[] {7}, answer.get(10, TimeUnit.SECONDS));
        left.get(10, TimeUnit.SECONDS);
        assertEquals(0, leaver.openConnections());
    }

    @Test
    void onlyAPortNobodyListensOnIsReportedAsRefused() throws Exception {
        TcpTransport caller = open();
        TcpTransport gone = open();
        Address nobody = new Address("127.0.0.1", gone.port());
        gone.close();
        ExecutionException refused = assertThrows(
                ExecutionException.class,
                () -> caller.request(nobody, new byte[] {1}, TIMEOUT).get(10, TimeUnit.SECONDS));
        assertInstanceOf(ConnectionRefusedException.class, refused.getCause());

        // Bound, but silent: the system accepts the connection, nobody answers.
        try (ServerSocket silent = new ServerSocket(TestPorts.free(1)[0], 1, InetAddress.getLoopbackAddress())) {
            Address to = new Address("127.0.0.1", silent.getLocalPort());
            ExecutionException late = assertThrows(
                    ExecutionException.class,
                    () -> caller.request(to, new byte[] {1}, Duration.ofMillis(300))
                            .get(10, TimeUnit.SECONDS));
            assertFalse(late.getCause() instanceof ConnectionRefusedException, () -> "" + late.getCause());
        }
    }

    /** The system words the message in its own language. */
    @Test
    void aRefusalIsRecognizedInAnyLanguage() {
        Duration soon = Duration.ofMillis(20);
        Duration late = Duration.ofSeconds(20);
        assertTrue(TcpTransport.refused(new ConnectException("Connection refused"), soon));
        assertTrue(TcpTransport.refused(new ConnectException("Connection refused"), late));
        assertTrue(TcpTransport.refused(new ConnectException("Connexion refusée"), soon));
        assertFalse(TcpTransport.refused(new ConnectException("Connexion terminée par expiration du délai"), late));
        assertFalse(TcpTransport.refused(new ConnectException("Connection timed out"), late));
        assertFalse(TcpTransport.refused(new NoRouteToHostException("No route to host"), soon));
        assertFalse(TcpTransport.refused(new SocketTimeoutException("Connect timed out"), soon));
    }

    /** The requests of the leaving member itself get their answers too. */
    @Test
    void aDrainWaitsForTheAnswersThisNodeExpects() throws Exception {
        TcpTransport leaver = open();
        TcpTransport peer = open();
        CountDownLatch go = new CountDownLatch(1);
        peer.start(request -> {
            await(go);
            return request;
        });
        CompletableFuture<byte[]> answer =
                leaver.request(new Address("127.0.0.1", peer.port()), new byte[] {7}, Duration.ofSeconds(20));
        CompletableFuture<Void> left = CompletableFuture.runAsync(() -> {
            leaver.drain(Duration.ofSeconds(20));
            leaver.close();
        });
        assertThrows(TimeoutException.class, () -> left.get(200, TimeUnit.MILLISECONDS));
        go.countDown();
        assertArrayEquals(new byte[] {7}, answer.get(10, TimeUnit.SECONDS));
        left.get(10, TimeUnit.SECONDS);
        ExecutionException late = assertThrows(
                ExecutionException.class,
                () -> leaver.request(new Address("127.0.0.1", peer.port()), new byte[] {8}, TIMEOUT)
                        .get(10, TimeUnit.SECONDS));
        assertInstanceOf(ConnectException.class, late.getCause());
    }

    /** A peer that never releases its link, and keeps asking, holds the drain for the grace period only. */
    @Test
    void aDrainLeavesALinkThatItsPeerKeeps() throws Exception {
        TcpTransport leaver = open();
        TcpTransport peer = open();
        leaver.start(request -> request);
        Address to = new Address("127.0.0.1", leaver.port());
        peer.request(to, new byte[] {1}, Duration.ofSeconds(10)).get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> left = CompletableFuture.runAsync(() -> leaver.drain(Duration.ofSeconds(20)));
        assertArrayEquals(
                new byte[] {2},
                peer.request(to, new byte[] {2}, Duration.ofSeconds(10)).get(10, TimeUnit.SECONDS));
        while (!left.isDone()) {
            peer.request(to, new byte[] {3}, Duration.ofSeconds(10)).get(10, TimeUnit.SECONDS);
            Thread.sleep(20);
        }
        left.get();
    }

    @Test
    void aDrainGivesUpOnAHandlerThatNeverAnswers() throws Exception {
        TcpTransport leaver = open();
        TcpTransport peer = open();
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        leaver.start(request -> {
            received.countDown();
            await(never);
            return request;
        });
        peer.request(new Address("127.0.0.1", leaver.port()), new byte[] {1}, Duration.ofSeconds(30));
        await(received);
        CompletableFuture.runAsync(() -> leaver.drain(Duration.ofSeconds(1))).get(10, TimeUnit.SECONDS);
        never.countDown();
    }

    private static void awaitThat(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(5);
        assertTrue(condition.getAsBoolean());
    }

    @Test
    void onlyTheLast1024DistinctSuccessfulDestinationsCountForReconnects() {
        var dials = new TcpTransport.DialHistory();
        Address first = new Address("localhost", 1);
        for (int port = 1; port <= 1024; port++) {
            dials.connected(new Address("localhost", port));
        }
        assertEquals(0, dials.reconnects());
        dials.connected(first); // refresh its position
        dials.connected(new Address("localhost", 1025));
        dials.connected(new Address("localhost", 2)); // now evicted
        assertEquals(1, dials.reconnects());
        dials.connected(first);
        assertEquals(2, dials.reconnects());
        dials.close();
        dials.connected(first);
        dials.connected(first);
        assertEquals(2, dials.reconnects());
    }

    @Test
    void largeConcurrentTrafficInBothDirectionsNeverStalls() throws Exception {
        // Each socket is written (requests, responses) and read at the same time with megabytes in
        // flight. On Windows this hangs for good when both ends of the I/O run on virtual threads.
        TcpTransport a = open();
        TcpTransport b = open();
        a.start(request -> request);
        b.start(request -> request);
        // The Windows qualification keeps the same connections busy beyond the write watchdog.
        long duration = Boolean.parseBoolean(System.getenv("LEGIO_TEST_TCP_SOAK"))
                ? Duration.ofSeconds(70).toNanos()
                : 0;
        long start = System.nanoTime();
        do {
            exchangeLargePayloads(a, b);
        } while (System.nanoTime() - start < duration);
    }

    private static void exchangeLargePayloads(TcpTransport a, TcpTransport b) throws Exception {
        Duration timeout = Duration.ofSeconds(20);
        byte[] payload = new byte[1024 * 1024];
        payload[payload.length - 1] = 7;
        List<CompletableFuture<byte[]>> pending = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            pending.add(a.request(new Address("127.0.0.1", b.port()), payload, timeout));
            pending.add(b.request(new Address("127.0.0.1", a.port()), payload, timeout));
        }
        for (CompletableFuture<byte[]> f : pending) {
            assertArrayEquals(payload, f.get(30, TimeUnit.SECONDS));
        }
    }

    @Test
    void onlyPlainLinuxConnectionsUseAdaptiveWrites() {
        assertTrue(TcpTransport.adaptiveWrites("Linux", false));
        assertFalse(TcpTransport.adaptiveWrites("Linux", true));
        assertFalse(TcpTransport.adaptiveWrites("Windows 11", false));
        assertFalse(TcpTransport.adaptiveWrites("Mac OS X", false));
    }

    @Test
    void everyConnectionHasAPlatformReaderAndBulkSender() throws Exception {
        TcpTransport server = open();
        server.start(request -> request);
        TcpTransport client = open();
        client.request(new Address("127.0.0.1", server.port()), new byte[] {1}, TIMEOUT)
                .get(3, TimeUnit.SECONDS);
        // getAllStackTraces lists platform threads only.
        List<String> names = Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getName)
                .filter(name -> name.endsWith(":" + server.port()))
                .sorted()
                .toList();
        assertEquals(List.of("legio-conn-127.0.0.1:" + server.port(), "legio-send-127.0.0.1:" + server.port()), names);
    }

    @Test
    void aRetryCanConnectWhileTheFirstHandshakeFailureIsStillBeingDelivered() throws Exception {
        var client = open(TransportFactory.Settings.DEFAULT_MESSAGE_BYTES);
        var blocked = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        Duration timeout = Duration.ofSeconds(5);
        var handshake = new PeerHandshake(TransportSecurity.NONE, timeout, (byte) 1);
        try (var peer = new ServerSocket(TestPorts.one(), 50, InetAddress.getLoopbackAddress())) {
            peer.setSoTimeout(5000);
            var to = new Address("127.0.0.1", peer.getLocalPort());
            var first = client.request(to, new byte[] {1}, timeout);
            first.whenComplete((response, failure) -> {
                blocked.countDown();
                release.orTimeout(10, TimeUnit.SECONDS).join();
            });
            peer.accept().close(); // Fail the handshake after registering the synchronous callback.
            assertTrue(blocked.await(5, TimeUnit.SECONDS));
            assertTrue(first.isCompletedExceptionally());

            var next = accept(peer, handshake);
            var retry = client.request(to, new byte[] {7}, timeout);
            assertFalse(retry.isCompletedExceptionally(), "retry reused the failed connection attempt");
            assertEcho(next, retry);
            assertEquals(0, awaitResponses(client, 1).reconnects(), "the first handshake failed");
            assertFalse(release.isDone(), "the failure callback must still be blocked");
        } finally {
            release.complete(null);
        }
    }

    @Test
    void aWriteThatStopsAdvancingClosesTheConnectionAndTheNextRequestOpensANewOne() throws Exception {
        aStuckWriteIsCut(TransportSecurity.NONE);
    }

    @Test
    void aStuckWriteIsCutUnderTlsToo() throws Exception {
        // Closing a TLS socket waits for the write in progress: the TCP socket has to go first.
        aStuckWriteIsCut(new TransportSecurity(TestCertificates.get().tls().sslContext(), false, null));
    }

    /** A peer whose first connection never reads its frames, and whose later ones answer. */
    private void aStuckWriteIsCut(TransportSecurity security) throws Exception {
        Duration writeTimeout = Duration.ofMillis(500);
        Duration patience = Duration.ofSeconds(60);
        PeerHandshake handshake = new PeerHandshake(security, Duration.ofSeconds(5), (byte) 1);
        try (ServerSocket peer = new ServerSocket(TestPorts.one(), 50, InetAddress.getLoopbackAddress())) {
            TransportFactory.Settings settings = new TransportFactory.Settings(
                    "127.0.0.1",
                    0,
                    false,
                    Duration.ofSeconds(5),
                    writeTimeout,
                    security,
                    TransportFactory.Settings.DEFAULT_MESSAGE_BYTES);
            TcpTransport client = (TcpTransport) TcpTransport.FACTORY.open(settings);
            transports.add(client);
            Address to = new Address("127.0.0.1", peer.getLocalPort());
            CompletableFuture<PeerHandshake.Session> silent = accept(peer, handshake);
            CompletableFuture<byte[]> first = client.request(to, new byte[] {1}, patience);
            PeerHandshake.Session kept = silent.get(10, TimeUnit.SECONDS);

            // Far more than the socket buffers and the queue hold: the callers block, then all fail.
            long start = System.nanoTime();
            List<CompletableFuture<byte[]>> stuck = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                stuck.add(CompletableFuture.supplyAsync(
                                () -> client.request(to, new byte[16 << 20], patience), Thread.ofVirtual()::start)
                        .thenCompose(answer -> answer));
            }
            long queued = 0;
            while (queued == 0 && !first.isDone() && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5)) {
                Thread.sleep(1);
                queued = client.stats().queuedBytes();
            }
            assertTrue(queued > 0, "frames waiting behind a blocked write");
            assertThrows(ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
            assertEquals(new TcpStats(0, 1, 0, 0, 0), client.stats());
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(millis >= writeTimeout.toMillis() - 50, "cut after " + millis + " ms only");

            CompletableFuture<PeerHandshake.Session> next = accept(peer, handshake);
            CompletableFuture<byte[]> answered = client.request(to, new byte[] {7}, patience);
            assertEcho(next, answered);
            for (CompletableFuture<byte[]> f : stuck) {
                assertTrue(f.isCompletedExceptionally(), "a request stayed blocked behind the stuck write");
            }
            kept.close();
            var stats = awaitResponses(client, 1);
            assertEquals(1, stats.stalledWriteClosures());
            assertEquals(1, stats.reconnects());
            assertTrue(stats.requestNanos() > 0);
            client.close();
            assertEquals(0, client.stats().queuedBytes());
            assertEquals(stats, client.stats());
        }
    }

    private static void assertEcho(CompletableFuture<PeerHandshake.Session> next, CompletableFuture<byte[]> answered)
            throws Exception {
        try (Socket socket = next.get(10, TimeUnit.SECONDS).socket()) {
            DataInputStream in = new DataInputStream(socket.getInputStream());
            int length = in.readInt();
            long id = in.readLong();
            in.readByte();
            byte[] body = new byte[length - FrameVersion.headerSize((byte) 1)];
            in.readFully(body);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            out.writeInt(length);
            out.writeLong(id);
            out.writeByte(1);
            out.write(body);
            out.flush();
            assertArrayEquals(new byte[] {7}, answered.get(10, TimeUnit.SECONDS));
        }
    }

    private static CompletableFuture<PeerHandshake.Session> accept(ServerSocket server, PeerHandshake handshake) {
        return CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return handshake.accept(server.accept());
                    } catch (java.io.IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                },
                Thread.ofPlatform().daemon()::start);
    }

    @Test
    void closingDuringTheFirstHandshakeDoesNotJoinAnUnstartedWriter() throws Exception {
        Duration patience = Duration.ofSeconds(10);
        PeerHandshake handshake = new PeerHandshake(TransportSecurity.NONE, patience, PeerHandshake.VERSION);
        try (var peer = new ServerSocket(TestPorts.one(), 50, InetAddress.getByName("127.0.0.1"))) {
            peer.setSoTimeout(5000);
            Address to = new Address("127.0.0.1", peer.getLocalPort());
            for (int i = 0; i < 50; i++) {
                TcpTransport client = open();
                var request = client.request(to, new byte[] {1}, patience);
                try (var socket = peer.accept()) {
                    // The dialer publishes the connection and starts its writers after this reply.
                    handshake.accept(socket);
                    client.close();
                    var failure = assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
                    assertTrue(failure.getCause() instanceof java.io.IOException, failure::toString);
                }
            }
        }
    }

    @Test
    void aHandshakeHasOneDeadlineHoweverItsBytesArrive() throws Exception {
        TcpTransport server = open();
        server.start(request -> request);
        // The hello up to its nonce, one byte per 200 ms: each read is on time, the whole is not.
        byte[] hello = ByteBuffer.allocate(38)
                .putInt(PeerHandshake.MAGIC)
                .put(ClusterProtocol.NUMBER)
                .array();
        int sent = 0;
        boolean closed = false;
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), server.port())) {
            socket.setSoTimeout(200);
            while (!closed && sent < hello.length) {
                try {
                    socket.getOutputStream().write(hello[sent++]);
                    closed = socket.getInputStream().read() < 0;
                } catch (SocketTimeoutException stillOpen) {
                    // the next byte
                } catch (SocketException reset) {
                    closed = true;
                }
            }
        }
        assertTrue(closed && sent < hello.length, sent + " bytes sent, closed " + closed);
    }

    @Test
    void everyClientBehindOneAddressConnectsWhenTheyAllStartTogether() throws Exception {
        // More than twice the 110 pods that a Kubernetes node runs by default.
        int clients = 250;
        TransportSecurity security =
                new TransportSecurity(TestCertificates.get().tls().sslContext(), false, null);
        Duration patience = Duration.ofSeconds(30);
        TcpTransport server = new TcpTransport("127.0.0.1", 0, false, patience, security);
        transports.add(server);
        server.start(request -> request);
        Address to = new Address("127.0.0.1", server.port());
        PeerHandshake handshake = new PeerHandshake(security, patience, PeerHandshake.VERSION);
        List<CompletableFuture<PeerHandshake.Session>> sessions = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            sessions.add(CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            return handshake.dial(connected(to, patience), to);
                        } catch (Exception e) {
                            throw new CompletionException(e);
                        }
                    },
                    Thread.ofVirtual()::start));
        }
        for (var session : sessions) {
            session.get(60, TimeUnit.SECONDS);
        }
        awaitThat(() -> server.openConnections() == clients);
        for (var session : sessions) {
            session.join().close();
        }
    }

    /** Tries again while the system's queue of the listening socket is full, as the nodes do. */
    private static Socket connected(Address to, Duration patience) throws Exception {
        long start = System.nanoTime();
        while (true) {
            try {
                return new Socket(to.host(), to.port());
            } catch (SocketException queueFull) {
                if (System.nanoTime() - start > patience.toNanos()) throw queueFull;
                Thread.sleep(5);
            }
        }
    }

    @Test
    void messagesHandedOverBeforeCloseStillLeave() throws Exception {
        // A node says it leaves, then closes: the others must hear it. The handler answers only at
        // the end: a socket closed with answers unread resets the connection, and that loses data.
        int messages = 200;
        CountDownLatch received = new CountDownLatch(messages);
        CountDownLatch answer = new CountDownLatch(1);
        TcpTransport server = open();
        server.start(request -> {
            received.countDown();
            if (request.length > 1) {
                await(answer);
            }
            return request;
        });
        TcpTransport client = open();
        Address to = new Address("127.0.0.1", server.port());
        client.request(to, new byte[1], TIMEOUT).get(3, TimeUnit.SECONDS);
        for (int i = 1; i < messages; i++) {
            client.request(to, new byte[10_000], TIMEOUT);
        }
        client.close();
        boolean all = received.await(5, TimeUnit.SECONDS);
        answer.countDown();
        assertTrue(all, received.getCount() + " messages lost");
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void aClosedTransportFreesItsPortAtOnce() throws Exception {
        // A node restarted at the same address binds the port right after the old one closed.
        // Before close() waited for the accept loop, most of these rebinds failed: the listening
        // socket stayed open until the virtual thread blocked in accept() ran again.
        for (int i = 0; i < 50; i++) {
            TcpTransport old = open();
            old.start(request -> request);
            int port = old.port();
            old.close();
            TcpTransport successor = new TcpTransport("127.0.0.1", port, false, TIMEOUT);
            transports.add(successor);
            successor.close();
        }
    }

    @Test
    void aFrameBodyGrowsWithTheBytesReceivedNotWithTheLengthAnnounced() {
        // A peer announces a frame near the limit and sends 20 bytes.
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(new byte[20]));
        long allocated = WireTest.allocatedBy(() -> assertThrows(
                EOFException.class,
                () -> TcpTransport.readBody(in, TransportFactory.Settings.DEFAULT_MESSAGE_BYTES - 10)));
        assertTrue(allocated < 2L * TcpTransport.READ_STEP, allocated + " bytes allocated for 20 bytes received");
    }

    @Test
    void aFrameBodyLargerThanOneStepIsReadWhole() throws Exception {
        byte[] sent = new byte[3 * TcpTransport.READ_STEP + 17];
        new java.util.Random(7).nextBytes(sent);
        assertArrayEquals(
                sent, TcpTransport.readBody(new DataInputStream(new ByteArrayInputStream(sent)), sent.length));
    }

    @Test
    void aMessageOfTheLargestSizeGoesAndALargerOneIsRefusedBeforeSending() throws Exception {
        int limit = TransportFactory.Settings.MIN_MESSAGE_BYTES;
        TcpTransport server = open(limit);
        server.start(request -> new byte[] {(byte) request.length, request[request.length - 1]});
        TcpTransport client = open(limit);
        Address to = new Address("127.0.0.1", server.port());
        byte[] largest = new byte[limit];
        largest[limit - 1] = 9;
        assertArrayEquals(
                new byte[] {0, 9},
                client.request(to, largest, Duration.ofSeconds(20)).get(30, TimeUnit.SECONDS));

        ExecutionException refused = assertThrows(
                ExecutionException.class,
                () -> client.request(to, new byte[limit + 1], TIMEOUT).get(3, TimeUnit.SECONDS));
        assertTrue(
                refused.getCause().getMessage().contains("maxMessageBytes"),
                refused.getCause().getMessage());
        // The connection stays open: the next request goes through.
        assertArrayEquals(
                new byte[] {1, 5}, client.request(to, new byte[] {5}, TIMEOUT).get(3, TimeUnit.SECONDS));
        assertEquals(0, awaitResponses(client, 2).reconnects());
    }

    @Test
    void aFrameAnnouncedAboveTheLimitClosesTheConnectionBeforeItsBodyIsRead() throws Exception {
        int limit = TransportFactory.Settings.MIN_MESSAGE_BYTES;
        TcpTransport server = open(limit);
        server.start(request -> request);
        int header = FrameVersion.headerSize((byte) 1);
        // At the limit: the transport waits for the body, the connection stays open.
        assertFalse(closedAfterAnnouncing(server.port(), header + limit));
        // One byte more: refused at once, nothing allocated for the body nor waited for.
        assertTrue(closedAfterAnnouncing(server.port(), header + limit + 1));
        // What a peer could announce before: 512 MiB.
        assertTrue(closedAfterAnnouncing(server.port(), 512 * 1024 * 1024));
    }

    /**
     * Whether the transport on {@code port} closes a plaintext legacy connection once it announces a
     * frame of {@code length} bytes and sends nothing more.
     */
    private static boolean closedAfterAnnouncing(int port, int length) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(2000);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            out.writeInt(PeerHandshake.MAGIC);
            out.writeByte(ClusterProtocol.NUMBER); // no flags: legacy frames; then a nonce
            out.writeByte(0);
            out.write(new byte[32]);
            out.flush();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            assertEquals(PeerHandshake.MAGIC, in.readInt());
            assertEquals(1, in.readByte());
            assertEquals(0, in.readByte()); // accepted
            try {
                // The transport may close as soon as it reads the length, while the rest is being written.
                out.writeInt(length);
                out.writeLong(1);
                out.writeByte(0);
                out.flush();
                return in.read() < 0;
            } catch (SocketTimeoutException waiting) {
                return false;
            } catch (SocketException reset) {
                return true;
            }
        }
    }

    private TcpTransport open(int maxMessageBytes) throws java.io.IOException {
        TcpTransport transport = (TcpTransport) TcpTransport.FACTORY.open(new TransportFactory.Settings(
                "127.0.0.1",
                0,
                false,
                Duration.ofSeconds(5),
                TransportFactory.Settings.DEFAULT_WRITE_TIMEOUT,
                TransportSecurity.NONE,
                maxMessageBytes));
        transports.add(transport);
        return transport;
    }

    private TcpTransport open() {
        try {
            TcpTransport transport = new TcpTransport("127.0.0.1", 0, false, TIMEOUT);
            transports.add(transport);
            return transport;
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
