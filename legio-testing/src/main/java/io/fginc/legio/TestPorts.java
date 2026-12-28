package io.fginc.legio;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Ports for the nodes of tests that open real sockets: use it instead of {@code new ServerSocket(0)}.
 *
 * <p>A port is drawn below the ephemeral range (49152 and up on macOS, 32768 and up on Linux), where
 * any outgoing connection, of this JVM or another, could take it between the probe and the bind of
 * the node. It is also <em>leased</em>: the JVM holds an exclusive lock on a file named after the
 * port, in a directory shared by every JVM of the user, until it exits (a crash releases it too).
 * Test JVMs of other Gradle builds, from other checkouts and in parallel, so never draw a port
 * leased here, and this JVM never draws the same port twice, even after a node closed it.
 *
 * <p>The port stays free to bind on 127.0.0.1 and on every address; the test must bind it itself
 * (a node, a server) or leave it unused (a closed port). A port that was handed out can be reused
 * by the test as often as it wants, for instance to restart a node.
 */
public final class TestPorts {

    // Below the ephemeral range, and apart from the 20000-32000 range of the demos' FreePorts, which
    // run in the same builds without leases.
    private static final int FIRST = 10_000;
    private static final int LAST = 20_000;

    /**
     * Held until the JVM exits, which releases the locks. A port is looked up here before its file is
     * opened: closing a second channel on a file locked by this JVM can release that lock.
     */
    private static final Set<Integer> LEASED = new HashSet<>();

    private static final List<FileChannel> CHANNELS = new ArrayList<>();

    private TestPorts() {}

    /** {@code n} distinct ports, leased and free right now; see the class comment. */
    public static int[] free(int n) {
        Set<Integer> ports = new LinkedHashSet<>();
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int attempts = 0;
        while (ports.size() < n) {
            if (++attempts > 100 * (n + 10)) {
                throw new IllegalStateException("no free port between " + FIRST + " and " + LAST);
            }
            int port = random.nextInt(FIRST, LAST);
            if (lease(port)) {
                ports.add(port);
            }
        }
        return ports.stream().mapToInt(Integer::intValue).toArray();
    }

    /** One port; see {@link #free(int)}. */
    public static int one() {
        return free(1)[0];
    }

    /**
     * Leases these exact ports, for a third-party test suite that binds fixed ports itself (the
     * JSR-107 TCK): tries each one until it is leased or {@code wait} has passed. Returns the ports
     * leased; the others are left alone (the suite then binds whatever it finds).
     */
    public static int[] hold(java.time.Duration wait, int... ports) {
        long deadline = System.nanoTime() + wait.toNanos();
        List<Integer> held = new ArrayList<>();
        for (int port : ports) {
            while (true) {
                if (lease(port)) {
                    held.add(port);
                    break;
                }
                if (System.nanoTime() > deadline) break;
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return held.stream().mapToInt(Integer::intValue).toArray();
                }
            }
        }
        return held.stream().mapToInt(Integer::intValue).toArray();
    }

    /** Takes the lease of {@code port} and checks it can be bound; gives the lease back if not. */
    private static synchronized boolean lease(int port) {
        if (LEASED.contains(port)) {
            return false;
        }
        FileChannel channel = null;
        try {
            channel = FileChannel.open(
                    directory().resolve("port-" + port), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            if (channel.tryLock() != null && bindable(port)) {
                CHANNELS.add(channel);
                LEASED.add(port);
                return true;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot lease test port " + port, e);
        }
        close(channel);
        return false;
    }

    /**
     * Nodes bind a specific address or all of them: a listener on either one makes the port unusable.
     * The two probes run one after the other: while one listens, Linux refuses the other bind, so
     * nesting them would find every port taken. The lease keeps other test JVMs off in between.
     */
    private static boolean bindable(int port) {
        return bindable(port, InetAddress.getLoopbackAddress()) && bindable(port, null);
    }

    /** Whether {@code port} can be bound on {@code address}, or on every address when it is null. */
    private static boolean bindable(int port, InetAddress address) {
        try (ServerSocket probe = new ServerSocket(port, 1, address)) {
            return probe.isBound();
        } catch (IOException taken) {
            return false;
        }
    }

    /**
     * The same directory for every JVM of the user: not {@code java.io.tmpdir}, which Gradle points
     * to a directory of each build.
     */
    private static Path directory() throws IOException {
        String temporary = System.getenv("TMPDIR");
        Path base = temporary != null && Files.isDirectory(Path.of(temporary))
                ? Path.of(temporary)
                : Files.isDirectory(Path.of("/tmp")) ? Path.of("/tmp") : Path.of(System.getProperty("java.io.tmpdir"));
        return Files.createDirectories(base.resolve("legio-test-ports-" + System.getProperty("user.name")));
    }

    private static void close(FileChannel channel) {
        if (channel != null) {
            try {
                channel.close();
            } catch (IOException ignored) {
                // nothing left to release
            }
        }
    }
}
