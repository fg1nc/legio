package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Members of this version against the connection opening of Legio 0.9.0, played byte for byte over real
 * sockets: neither side ever sends the other a message.
 */
class OtherVersionTest {

    private static final int MAGIC = 0x4C47494F;
    private static final byte WRONG_VERSION = 4;

    private final List<AutoCloseable> open = new CopyOnWriteArrayList<>();
    private final String cluster = "versions-" + UUID.randomUUID();

    @AfterEach
    void close() throws Exception {
        for (AutoCloseable resource : open.reversed()) resource.close();
    }

    @Test
    void aMemberRefusesToStartNextToAnEarlierVersion() throws Exception {
        var old = new Member090();
        int port = TestPorts.one();
        LegioException refused = assertThrows(LegioException.class, () -> start(port, old.port()));
        String message = refused.getMessage();
        assertTrue(message.contains("127.0.0.1:" + old.port() + " runs Legio 0.9.0"), message);
        assertTrue(message.contains("this member runs Legio "), message);
        assertTrue(message.contains("https://docs.getlegio.dev/upgrade/"), message);
        assertEquals(0, old.framed.get(), "bytes of messages sent to the member of 0.9.0");
        new ServerSocket(port, 1, InetAddress.getLoopbackAddress()).close(); // the port is free again
    }

    @Test
    void aLiteMemberIsRefusedToo() throws Exception {
        var old = new Member090();
        assertThrows(
                LegioException.class,
                () -> open.add(LegioNode.start(
                        config(TestPorts.one(), old.port()).liteMember(true).build())));
        assertEquals(0, old.framed.get());
    }

    @Test
    void anEarlierVersionIsRefusedBeforeItsFirstMessage() throws Exception {
        int port = TestPorts.one();
        LegioNode node = start(port);
        node.<String, String>memberMap("orders").put("k", "v");
        try (Socket dialer = new Socket(InetAddress.getLoopbackAddress(), port)) {
            dialer.setSoTimeout(5000);
            dialer.getOutputStream().write(hello090());
            var in = new DataInputStream(dialer.getInputStream());
            assertEquals(MAGIC, in.readInt());
            byte protocol = in.readByte();
            assertTrue(protocol > 2, "0.9.0 speaks 1 and 2, and must not find its own number: " + protocol);
            assertEquals(WRONG_VERSION, in.readByte());
            in.readAllBytes(); // the connection is closed by the member
        }
        assertEquals(1, node.members().size());
        assertEquals("v", node.memberMap("orders").get("k"));
    }

    @Test
    void aRunningMemberKeepsAwayFromAnEarlierVersionItMeetsLater() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode node = start(ports[0], ports[1]); // nobody there yet: starts alone
        node.<String, String>memberMap("orders").put("k", "v");
        var old = new Member090(ports[1]);
        old.awaitCalls(3);
        assertEquals(0, old.framed.get());
        assertEquals(1, node.members().size());
        assertEquals("v", node.memberMap("orders").get("k"));
    }

    private LegioNode start(int port, int... seeds) {
        LegioNode node = LegioNode.start(config(port, seeds).build());
        open.add(node);
        return node;
    }

    private LegioConfig.Builder config(int port, int... seeds) {
        var builder = LegioConfig.builder()
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .syncInterval(Duration.ofMillis(100))
                .callTimeout(Duration.ofMillis(1500));
        for (int seed : seeds) builder.seeds("127.0.0.1:" + seed);
        return builder;
    }

    /** What 0.9.0 sends first on a connection it opens: no secret, frames of format 2 understood. */
    private static byte[] hello090() {
        return ByteBuffer.allocate(38).putInt(MAGIC).put((byte) 1).put((byte) 2).array();
    }

    /** The accepting side of 0.9.0: it opens connections of versions 1 and 2, and refuses the others. */
    private final class Member090 implements AutoCloseable {
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger framed = new AtomicInteger();
        private final ServerSocket server;

        Member090() throws IOException {
            this(TestPorts.one());
        }

        Member090(int port) throws IOException {
            server = new ServerSocket(port, 50, InetAddress.getLoopbackAddress());
            open.add(this);
            Thread.ofVirtual().start(() -> {
                while (!server.isClosed()) {
                    try (Socket socket = server.accept()) {
                        serve(socket);
                    } catch (IOException closed) {
                        // the next one
                    }
                }
            });
        }

        int port() {
            return server.getLocalPort();
        }

        private void serve(Socket socket) throws IOException {
            socket.setSoTimeout(500);
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());
            byte[] hello = in.readNBytes(38);
            calls.incrementAndGet();
            assertArrayEquals(new byte[] {'L', 'G', 'I', 'O'}, java.util.Arrays.copyOf(hello, 4));
            boolean known = hello[4] >= 1 && hello[4] <= 2;
            out.writeInt(MAGIC);
            out.writeByte(2);
            out.writeByte(known ? 0 : WRONG_VERSION);
            out.flush();
            if (!known) return;
            try {
                while (in.read() >= 0) framed.incrementAndGet();
            } catch (SocketTimeoutException | SocketException | EOFException over) {
                // counted what came
            }
        }

        void awaitCalls(int count) throws InterruptedException {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (calls.get() < count && System.nanoTime() < deadline) Thread.sleep(20);
            assertTrue(calls.get() >= count, "only " + calls + " connections");
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }
}
