package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

/** The accept loop, on a listening socket that plays a script; it closes at the end of it. */
class AcceptorTest {

    private static final Duration LONG = Duration.ofMinutes(5);

    @Test
    void oneMoreHandshakeThanAnAddressMayHaveReplacesItsOldest() throws Exception {
        var first = new Peer(1);
        var other = new Peer(2);
        var second = new Peer(1);
        var third = new Peer(1);
        var acceptor = new Acceptor(new Script(other, first, second, third), LONG, 10, 2);

        acceptor.run(socket -> {});

        assertTrue(first.isClosed());
        assertFalse(acceptor.finished(first));
        for (Peer kept : List.of(other, second, third)) {
            assertFalse(kept.isClosed());
            assertTrue(acceptor.finished(kept));
        }
    }

    @Test
    void oneMoreHandshakeThanTheTotalReplacesTheOldestOfAll() throws Exception {
        var peers = new Peer[] {new Peer(1), new Peer(2), new Peer(3), new Peer(4)};
        var acceptor = new Acceptor(new Script((Object[]) peers), LONG, 3, 2);

        acceptor.run(socket -> {});

        assertEquals(
                List.of(true, false, false, false),
                Arrays.stream(peers).map(Socket::isClosed).toList());
    }

    @Test
    void aFinishedHandshakeIsNoLongerCounted() throws Exception {
        var peers = new Peer[20];
        Arrays.setAll(peers, i -> new Peer(1));
        var acceptor = new Acceptor(new Script((Object[]) peers), LONG, 2, 1);
        var ended = new ArrayList<Boolean>();

        acceptor.run(socket -> ended.add(acceptor.finished(socket)));

        assertEquals(20, ended.stream().filter(own -> own).count());
        assertTrue(Arrays.stream(peers).noneMatch(Socket::isClosed));
    }

    @Test
    void aFailingAcceptIsRetriedAfterALongerAndLongerPauseAndLoggedOnce() throws Exception {
        var failure = new IOException("Too many open files");
        var peer = new Peer(1);
        var script = new Script(failure, failure, failure, failure, peer);
        var accepted = new ArrayList<Socket>();
        try (var logs = new Logs()) {
            new Acceptor(script, LONG).run(accepted::add);

            assertEquals(List.of(peer), accepted);
            assertEquals(1, logs.records.size());
            assertEquals(failure, logs.records.getFirst().getThrown());
        }
        for (int i = 0; i < 4; i++) {
            long pause = TimeUnit.NANOSECONDS.toMillis(script.calls.get(i + 1) - script.calls.get(i));
            assertTrue(pause >= 10L << i, "pause " + i + ": " + pause + " ms");
        }
    }

    /** What {@code accept()} returns or throws, in order. */
    private static final class Script extends ServerSocket {
        private final Queue<Object> steps;
        final List<Long> calls = new ArrayList<>();

        Script(Object... steps) throws IOException {
            this.steps = new ArrayDeque<>(List.of(steps));
        }

        @Override
        public Socket accept() throws IOException {
            calls.add(System.nanoTime());
            Object step = steps.remove();
            if (steps.isEmpty()) {
                close();
            }
            if (step instanceof IOException failure) {
                throw failure;
            }
            return (Socket) step;
        }
    }

    /** An accepted connection from 192.0.2.{@code host}. */
    private static final class Peer extends Socket {
        private final InetAddress address;

        Peer(int host) {
            try {
                address = InetAddress.getByAddress(new byte[] {(byte) 192, 0, 2, (byte) host});
            } catch (UnknownHostException e) {
                throw new IllegalArgumentException(e);
            }
        }

        @Override
        public InetAddress getInetAddress() {
            return address;
        }
    }

    private static final class Logs extends Handler implements AutoCloseable {
        final List<LogRecord> records = new ArrayList<>();
        private final Logger logger = Logger.getLogger(Acceptor.class.getName());

        Logs() {
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
