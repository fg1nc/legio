package io.fginc.legio.internal.net;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/**
 * Accepts the connections of the other nodes, and bounds those whose {@link PeerHandshake} is not
 * finished.
 *
 * <p>A handshake takes a few milliseconds, so those in progress are few, even when a whole cluster
 * or hundreds of clients behind one address start together. Past {@link #MAX_PENDING} of them, or
 * {@link #MAX_PENDING_PER_ADDRESS} from one address, the <em>oldest</em> is closed to make room: the
 * node that has just connected always gets its turn. Each one also has a single deadline, however
 * its bytes arrive. Connections past their handshake are not counted and have no limit here.
 */
final class Acceptor {

    /** Handshakes in progress at the same time. Each holds a file descriptor. */
    static final int MAX_PENDING = 1024;

    /**
     * Of these, at most this many from one address: several times the pods of one Kubernetes node,
     * which can all connect from the address of that node.
     */
    static final int MAX_PENDING_PER_ADDRESS = 512;

    /**
     * The whole of a handshake, in times the limit of one read: TLS, the hello and the proof of the
     * secret each have theirs. A peer slowed down by a loaded machine is not cut before it gives up.
     */
    private static final int ROUNDS = 3;

    /** After a failing {@code accept()}: the first pause, doubled at each new failure. */
    private static final Duration FIRST_PAUSE = Duration.ofMillis(10);

    private static final Duration LONGEST_PAUSE = Duration.ofSeconds(1);

    private static final System.Logger LOG = System.getLogger(Acceptor.class.getName());

    private final ServerSocket server;
    private final Duration deadline;
    private final int maxPending;
    private final int maxPerAddress;
    /** Sockets whose handshake is in progress, oldest first, each with the timer of its deadline. */
    private final Map<Socket, CompletableFuture<Void>> pending = new LinkedHashMap<>();

    private final Occasional failures = new Occasional();
    private final Occasional evictions = new Occasional();

    /** @param readTimeout the limit of each read of a handshake; the whole has {@value #ROUNDS} times that */
    Acceptor(ServerSocket server, Duration readTimeout) {
        this(
                server,
                Duration.ofMillis(ROUNDS * Math.min(Integer.MAX_VALUE, readTimeout.toMillis())),
                MAX_PENDING,
                MAX_PENDING_PER_ADDRESS);
    }

    /** @param deadline from the connection to the end of its handshake */
    Acceptor(ServerSocket server, Duration deadline, int maxPending, int maxPerAddress) {
        this.server = server;
        this.deadline = deadline;
        this.maxPending = maxPending;
        this.maxPerAddress = maxPerAddress;
    }

    /**
     * Accepts until the listening socket is closed. {@code handshake} must not block; it ends with
     * {@link #finished}.
     */
    void run(Consumer<Socket> handshake) {
        Duration pause = FIRST_PAUSE;
        while (!server.isClosed()) {
            Socket socket;
            try {
                socket = server.accept();
            } catch (IOException e) {
                if (!server.isClosed()) {
                    failures.warn("Accept failed on port " + server.getLocalPort(), e);
                    pause(pause);
                    pause = pause.multipliedBy(2).compareTo(LONGEST_PAUSE) < 0 ? pause.multipliedBy(2) : LONGEST_PAUSE;
                }
                continue;
            }
            pause = FIRST_PAUSE;
            admit(socket);
            handshake.accept(socket);
        }
    }

    /** Waits; closing the listening socket, then unparking this thread, ends the wait. */
    private void pause(Duration pause) {
        long start = System.nanoTime();
        long left = pause.toNanos();
        while (left > 0 && !server.isClosed()) {
            LockSupport.parkNanos(left);
            left = pause.toNanos() - (System.nanoTime() - start);
        }
    }

    private void admit(Socket socket) {
        CompletableFuture<Void> timer = new CompletableFuture<>();
        Socket evicted;
        synchronized (pending) {
            evicted = oldestInExcess(socket.getInetAddress());
            finished(evicted);
            pending.put(socket, timer);
        }
        timer.orTimeout(deadline.toMillis(), TimeUnit.MILLISECONDS).exceptionally(expired -> {
            if (finished(socket)) {
                close(socket);
            }
            return null;
        });
        if (evicted != null) {
            evictions.warn(
                    "Connection from " + evicted.getInetAddress().getHostAddress()
                            + " closed before the end of its handshake, to make room for a new one: at most "
                            + maxPending + " handshakes at a time, " + maxPerAddress + " per address",
                    null);
            close(evicted);
        }
    }

    /** What to close before one more handshake from {@code address}, or {@code null}. */
    private Socket oldestInExcess(InetAddress address) {
        Socket oldest = null;
        int same = 0;
        for (Socket s : pending.keySet()) {
            if (s.getInetAddress().equals(address) && same++ == 0) {
                oldest = s;
            }
        }
        if (same >= maxPerAddress) {
            return oldest;
        }
        return pending.size() >= maxPending ? pending.keySet().iterator().next() : null;
    }

    /**
     * Ends the handshake of {@code socket}: its deadline no longer applies.
     *
     * @return false when this class has closed the socket, or the handshake had ended already
     */
    boolean finished(Socket socket) {
        CompletableFuture<Void> timer;
        synchronized (pending) {
            timer = pending.remove(socket);
        }
        if (timer == null) {
            return false;
        }
        timer.complete(null);
        return true;
    }

    private static void close(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // closing anyway
        }
    }

    /** A warning at most once a minute, with the number of those left out. For one thread. */
    private static final class Occasional {
        private static final long INTERVAL = TimeUnit.MINUTES.toNanos(1);
        private long last = System.nanoTime() - INTERVAL;
        private long skipped;

        void warn(String message, Throwable cause) {
            long now = System.nanoTime();
            if (now - last < INTERVAL) {
                skipped++;
                return;
            }
            LOG.log(
                    System.Logger.Level.WARNING,
                    skipped == 0 ? message : message + " (and " + skipped + " times since the last warning)",
                    cause);
            last = now;
            skipped = 0;
        }
    }
}
