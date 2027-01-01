package io.fginc.legio.internal.net;

import io.fginc.legio.TcpLinkStats;
import io.fginc.legio.TcpStats;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.PeerDirectoryProvider;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import io.fginc.legio.spi.TransportFactory;
import io.fginc.legio.spi.TransportSecurity;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.BindException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import javax.net.ssl.SSLSocket;

/**
 * Default {@link Transport}: TCP, one outbound connection per peer opened on first use. Every
 * request is served on its own virtual thread, so a handler may block (on backups, on a migration).
 *
 * <p>Each connection has a platform reader and a platform sender. On Linux without TLS,
 * a virtual sender handles isolated frames between bursts (see {@link FrameWriter}). Windows
 * keeps all socket I/O on platform threads because a lost JDK poller wakeup can otherwise
 * block simultaneous reads and writes indefinitely.
 *
 * <p>A write that does not advance for the write timeout closes its connection: the requests in
 * progress on it fail, and the next request to that peer opens a new one.
 *
 * <p>Each connection first goes through a {@link PeerHandshake}: TLS 1.3 with certificates on both
 * sides and a proof of the cluster secret, as the {@link TransportSecurity} asks, then a protocol
 * hello. A refused peer is logged once per kind of refusal and address, as a warning that says
 * what to fix; repeats are logged at debug level.
 *
 * <p>{@link #renewLinks} replaces open links without losing a request: the new link opens first, then the
 * old one takes no new request and closes once those in progress are answered.
 *
 * <p><b>Leaving in order.</b> A member that leaves calls {@link #stopAccepting}, tells the others,
 * then calls {@link #drain} before {@link #close()}. Each of the others calls {@link #release} when it
 * hears of it. Its link then closes from the side that sends the requests, once all are answered, so
 * that none is lost on the way. Nothing says so on the wire: a peer that does not release its link
 * has {@link #GRACE} to send what it began before it heard of the departure.
 *
 * <p>Frame: {@code int length | long id | byte kind (0 request, 1 response) | [byte version for v2] | payload}.
 */
public final class TcpTransport implements Transport {

    /** Opens a TCP transport; the default {@link TransportFactory}. */
    public static final TransportFactory FACTORY = factory(PeerHandshake.VERSION);

    public static TransportFactory factory(int maximum) {
        return factory(maximum, null);
    }

    public static TransportFactory factory(int maximum, Path trustDirectory) {
        return settings -> new TcpTransport(
                settings.bindAddress(),
                settings.port(),
                settings.autoIncrement(),
                settings.connectTimeout(),
                settings.writeTimeout(),
                settings.security(),
                (byte) maximum,
                settings.maxMessageBytes(),
                trustDirectory);
    }

    private static final System.Logger LOG = System.getLogger(TcpTransport.class.getName());
    /** A frame body is allocated by steps of at most this, doubling, as its bytes arrive. */
    static final int READ_STEP = 1024 * 1024;

    private static final byte REQUEST = 0;
    private static final byte RESPONSE = 1;
    /** Refusals remembered for log-once; past this many, the memory starts over. */
    private static final int MAX_WARNED = 1024;
    /** How long {@link #close()} waits for the accept loop to let go of the listening socket. */
    private static final Duration RELEASE_TIMEOUT = Duration.ofSeconds(10);

    /** How long {@link #close()} lets the frames already handed over leave. */
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(1);

    /** No system gives up on a silent host sooner: it sends its first packet again after a second. */
    private static final Duration SYSTEM_TIMEOUT = Duration.ofSeconds(1);

    /** How long {@link #drain} serves a link that its peer does not {@linkplain #release release}. */
    static final Duration GRACE = Duration.ofMillis(500);

    private final ServerSocket server;
    private volatile RequestHandler handler;
    private final Duration connectTimeout;
    private final Duration writeTimeout;
    /** Largest payload sent or accepted; see {@link TransportFactory.Settings#maxMessageBytes()}. */
    private final int maxPayload;

    private final PeerHandshake handshake;
    private final PeerDirectoryProvider.Directory directory;
    private Thread monitor;
    private final Set<String> warned = ConcurrentHashMap.newKeySet();
    private final Map<Address, Connection> outbound = new ConcurrentHashMap<>();
    private final Map<Address, CompletableFuture<Connection>> connecting = new ConcurrentHashMap<>();
    private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
    private final DialHistory dials = new DialHistory();
    private final AtomicLong stalledWriteClosures = new AtomicLong();
    private final LongAdder responses = new LongAdder();
    private final LongAdder requestNanos = new LongAdder();
    private final AtomicLong connectionIds = new AtomicLong();
    private final AtomicLong ids = new AtomicLong();
    private final AtomicBoolean watched = new AtomicBoolean();
    /** Accepted sockets whose handshake is in progress. */
    private final AtomicInteger handshakes = new AtomicInteger();

    /** Requests of this node that wait for a connection to open. */
    private final AtomicInteger dialing = new AtomicInteger();

    private final Acceptor acceptor;
    private volatile Thread acceptLoop;
    private volatile boolean closed;

    /** Plaintext transport without peer authentication; see the full constructor. */
    public TcpTransport(String bindAddress, int port, boolean autoIncrement, Duration connectTimeout)
            throws IOException {
        this(bindAddress, port, autoIncrement, connectTimeout, TransportSecurity.NONE);
    }

    /**
     * Binds {@code port}, or the next free one up to +100 when {@code autoIncrement}.
     *
     * @param connectTimeout bounds opening a connection, and each read of its handshake; the whole
     *                       handshake of an accepted one has three times that
     * @param security       TLS and cluster secret every connection must use
     */
    public TcpTransport(
            String bindAddress, int port, boolean autoIncrement, Duration connectTimeout, TransportSecurity security)
            throws IOException {
        this(
                bindAddress,
                port,
                autoIncrement,
                connectTimeout,
                TransportFactory.Settings.DEFAULT_WRITE_TIMEOUT,
                security,
                PeerHandshake.VERSION,
                TransportFactory.Settings.DEFAULT_MESSAGE_BYTES,
                null);
    }

    private TcpTransport(
            String bindAddress,
            int port,
            boolean autoIncrement,
            Duration connectTimeout,
            Duration writeTimeout,
            TransportSecurity security,
            byte maximum,
            int maxPayload,
            Path trustDirectory)
            throws IOException {
        this.directory = trustDirectory == null ? null : PeerDirectoryProvider.managed(trustDirectory);
        this.connectTimeout = connectTimeout;
        this.writeTimeout = writeTimeout;
        this.maxPayload = maxPayload;
        this.handshake = new PeerHandshake(security, connectTimeout, maximum);
        int last = autoIncrement ? Math.min(65535, port + 100) : port;
        ServerSocket bound = null;
        BindException failure = null;
        for (int p = port; p <= last && bound == null; p++) {
            ServerSocket candidate = new ServerSocket();
            try {
                candidate.setReuseAddress(true);
                candidate.bind(new InetSocketAddress(bindAddress, p), 128);
                bound = candidate;
            } catch (BindException e) {
                candidate.close();
                failure = e;
            }
        }
        if (bound == null) {
            throw new IOException("no free port between " + port + " and " + last, failure);
        }
        this.server = bound;
        this.acceptor = new Acceptor(server, connectTimeout);
    }

    /** Collect the existing queue sizes only on demand, one writer lock at a time. */
    public TcpStats stats() {
        long queued = 0;
        for (Connection c : connections) {
            queued += c.writer.queuedBytes();
        }
        return new TcpStats(
                queued, stalledWriteClosures.get(), dials.reconnects(), responses.sum(), requestNanos.sum());
    }

    /** Connections open now in both directions, those that only finish their requests included. */
    int openConnections() {
        return connections.size();
    }

    @Override
    public int port() {
        return server.getLocalPort();
    }

    @Override
    public void start(RequestHandler handler) {
        this.handler = handler;
        if (directory != null) {
            monitor = Thread.ofVirtual()
                    .name("legio-trust-" + port())
                    .start(() -> directory.monitor(() -> {
                        for (Connection c : connections) {
                            if (!c.approved()) c.closeStalled();
                        }
                    }));
        }
        acceptLoop = Thread.ofVirtual().name("legio-accept-" + port()).start(() -> acceptor.run(this::accepted));
    }

    @Override
    public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
        if (closed) {
            return CompletableFuture.failedFuture(new ConnectException("transport closed"));
        }
        Connection open = outbound.get(to);
        if (open != null && open.open) {
            // Already connected: one timer, no extra stage.
            return open.request(payload, timeout);
        }
        // The payload leaves only once a connection is open, and never after the request gave up:
        // until then, any failure is a ConnectException (never sent).
        AtomicBoolean decided = new AtomicBoolean();
        CompletableFuture<byte[]> answer = new CompletableFuture<>();
        dialing.incrementAndGet();
        connect(to).whenComplete((connection, failure) -> {
            if (!decided.compareAndSet(false, true)) {
                dialing.decrementAndGet();
                return; // timed out before a connection opened: not sent
            }
            if (failure != null) {
                dialing.decrementAndGet();
                answer.completeExceptionally(notSent(to, failure));
                return;
            }
            CompletableFuture<byte[]> sent = connection.request(payload, timeout);
            dialing.decrementAndGet();
            sent.whenComplete((bytes, error) -> {
                if (error != null) {
                    answer.completeExceptionally(error);
                } else {
                    answer.complete(bytes);
                }
            });
        });
        return answer.orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS)
                .exceptionallyCompose(error -> CompletableFuture.failedFuture(
                        error instanceof TimeoutException && decided.compareAndSet(false, true)
                                ? new ConnectException("No connection to " + to + " within " + timeout)
                                : error));
    }

    /** A failure to open a connection: the request never left. */
    private static ConnectException notSent(Address to, Throwable failure) {
        Throwable cause = failure instanceof CompletionException c && c.getCause() != null ? c.getCause() : failure;
        if (cause instanceof ConnectException refused) {
            return refused;
        }
        ConnectException notSent = new ConnectException("Cannot connect to " + to + ": " + cause.getMessage());
        notSent.initCause(cause);
        return notSent;
    }

    /** Refuses new connections once it returns; those open, or in their handshake, keep working. */
    public void stopAccepting() {
        try {
            server.close();
        } catch (IOException ignored) {
            // leaving anyway
        }
        awaitAcceptLoop();
    }

    /**
     * Lets go of the link to a member that leaves: it closes once its requests in progress are
     * answered, and a later request to {@code peer} opens a new one, or fails as never sent.
     */
    public void release(Address peer) {
        Connection link = outbound.remove(peer);
        if (link != null) {
            link.retire();
        }
    }

    /**
     * Waits, at most {@code limit}, until nothing is left to lose by closing: the requests of the
     * peers are answered, those of this node too, and each peer has {@linkplain #release released} its
     * link or had {@link #GRACE} to do so. Incoming requests are served meanwhile, so the
     * handler must already refuse them, and the callers of this node must send no new one.
     */
    public void drain(Duration limit) {
        stopAccepting();
        long start = System.nanoTime();
        try {
            for (long spent = 0; spent < limit.toNanos(); spent = System.nanoTime() - start) {
                if (settled(spent < GRACE.toNanos())) {
                    return;
                }
                Thread.sleep(2);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** In the order a request goes through: a handler sends its own before it answers, on a link that may have to open. */
    private boolean settled(boolean awaitingRelease) {
        if (handshakes.get() > 0) {
            return false;
        }
        for (Connection c : connections) {
            if (c.serving.get() > 0 || awaitingRelease && c.peer == null) return false;
        }
        if (dialing.get() > 0) {
            return false;
        }
        for (Connection c : connections) {
            if (c.pending.keys().hasMoreElements()) return false;
        }
        return true;
    }

    /**
     * Closes the listening socket and every connection. On return the port is free again: a node
     * restarted at the same address can bind it at once. Messages already handed over still leave,
     * unless a peer has stopped reading.
     */
    @Override
    public void close() {
        closed = true;
        if (monitor != null) monitor.interrupt();
        try {
            server.close();
        } catch (IOException ignored) {
            // closing anyway
        }
        awaitAcceptLoop();
        List<Connection> open = List.copyOf(connections);
        open.forEach(c -> c.writer.finish());
        long deadline = System.nanoTime() + DRAIN_TIMEOUT.toNanos();
        open.forEach(c -> c.awaitWritten(deadline));
        connections.forEach(Connection::close);
        dials.close();
    }

    /**
     * Waits until the accept loop has left {@code accept()}. While a thread is blocked there, the
     * JDK only signals it on close: the listening socket stays open, its port bound, until that
     * thread runs again and the last one out releases it. On a busy machine that can be well after
     * {@code close()} returned.
     */
    private void awaitAcceptLoop() {
        Thread loop = acceptLoop;
        if (loop == null || loop == Thread.currentThread()) {
            return;
        }
        LockSupport.unpark(loop); // from its pause after a failure
        try {
            if (!loop.join(RELEASE_TIMEOUT)) {
                LOG.log(System.Logger.Level.WARNING, loop.getName() + " still holds its port after " + RELEASE_TIMEOUT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * The open connection to {@code to}, or the attempt in progress. Connecting runs on its own
     * virtual thread: a silent peer must never block the caller (heartbeats, or a thread holding
     * the membership lock). Requests that arrive meanwhile share the same attempt.
     */
    private CompletableFuture<Connection> connect(Address to) {
        CompletableFuture<Connection> pending = connecting.get(to);
        if (pending != null) {
            return pending;
        }
        CompletableFuture<Connection> attempt = new CompletableFuture<>();
        pending = connecting.putIfAbsent(to, attempt);
        if (pending != null) {
            return pending;
        }
        return attempt.completeAsync(
                () -> {
                    try {
                        // A previous attempt may have published a connection since request() checked.
                        Connection open = outbound.get(to);
                        return open != null && open.open ? open : openConnection(to, false);
                    } catch (IOException e) {
                        throw new CompletionException(e);
                    } finally {
                        // Unpublish before completion: synchronous callbacks can block or retry the request.
                        connecting.remove(to, attempt);
                    }
                },
                Thread.ofVirtual().name("legio-connect-" + to)::start);
    }

    /**
     * Replaces, one after the other, the links this node opened before {@code dialedBefore} (a {@link
     * System#nanoTime()}), so that both ends present their present certificate. A link whose peer cannot
     * be joined again, or refuses, stays as it is. Links the peers opened are theirs to renew. Blocks
     * while it connects.
     */
    public void renewLinks(long dialedBefore) {
        for (Connection link : List.copyOf(outbound.values())) {
            if (closed) {
                return;
            }
            if (!link.open || link.dialed - dialedBefore >= 0) {
                continue;
            }
            try {
                openConnection(link.peer, true);
            } catch (IOException e) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Link with " + link.peer + " not renewed: "
                                + e.getClass().getSimpleName());
            }
        }
    }

    /** Warns again about peers refused before: the TLS material changed, the reason may have too. */
    public void forgetRefusals() {
        warned.clear();
    }

    private Connection openConnection(Address to, boolean renewal) throws IOException {
        long dialed = System.nanoTime();
        Socket socket = new Socket();
        InetSocketAddress address = new InetSocketAddress(to.host(), to.port());
        long connecting = System.nanoTime();
        try {
            socket.connect(address, (int) connectTimeout.toMillis());
        } catch (IOException e) {
            Duration took = Duration.ofNanos(System.nanoTime() - connecting);
            socket.close();
            throw refused(e, took) ? new ConnectionRefusedException(to) : e;
        }
        PeerHandshake.Session secured;
        try {
            secured = handshake.dial(socket, to);
        } catch (IOException e) {
            socket.close();
            if (e instanceof HandshakeException refused) {
                warnOnce(refused, to.toString());
            }
            throw e;
        }
        Connection c;
        try {
            c = open(secured, to, dialed);
        } catch (IOException e) {
            socket.close();
            throw e;
        }
        if (!renewal) {
            dials.connected(to);
        }
        Connection previous = outbound.put(to, c);
        if (previous != null) {
            previous.retire();
        }
        // The reader can have closed the connection before it was published.
        if (!c.open) {
            outbound.remove(to, c);
        }
        return c;
    }

    /**
     * Whether the peer's host refused the connection. The JDK also throws a {@link ConnectException}
     * when the system gives up on a silent host, which takes it {@link #SYSTEM_TIMEOUT} at least. The
     * message tells them apart after that, when the system writes it in English.
     *
     * @param took from the start of the connection to its failure
     */
    static boolean refused(IOException e, Duration took) {
        return e instanceof ConnectException
                && (took.compareTo(SYSTEM_TIMEOUT) < 0
                        || e.getMessage() != null && e.getMessage().contains("refused"));
    }

    private void accepted(Socket socket) {
        handshakes.incrementAndGet();
        // The handshake waits on the peer (TLS, secret): never on the accept loop.
        Thread.ofVirtual()
                .name("legio-handshake-" + socket.getRemoteSocketAddress())
                .start(() -> accept(socket));
    }

    private void accept(Socket socket) {
        try {
            PeerHandshake.Session secured = handshake.accept(socket);
            if (!acceptor.finished(socket)) {
                throw new SocketTimeoutException("Handshake not finished in time");
            }
            open(secured, null, 0);
        } catch (IOException e) {
            boolean cut = !acceptor.finished(socket);
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing anyway
            }
            if (!cut && e instanceof HandshakeException refused) {
                warnOnce(refused, socket.getInetAddress().getHostAddress());
            } else if (!closed) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Handshake with " + socket.getRemoteSocketAddress() + " failed: "
                                + e.getClass().getSimpleName());
            }
        } finally {
            handshakes.decrementAndGet();
        }
    }

    /** Warns about a refused peer the first time this kind of refusal happens with it. */
    private void warnOnce(HandshakeException refused, String peer) {
        if (closed) {
            return;
        }
        if (warned.size() >= MAX_WARNED) {
            warned.clear();
        }
        boolean first = warned.add(refused.reason() + " " + peer);
        LOG.log(
                first ? System.Logger.Level.WARNING : System.Logger.Level.DEBUG,
                first ? "Connection refused: " + refused.getMessage() : "Connection refused");
    }

    private Connection open(PeerHandshake.Session session, Address peer, long dialed) throws IOException {
        Socket socket = session.socket();
        socket.setTcpNoDelay(true);
        socket.setKeepAlive(true);
        Connection c = new Connection(session, peer, dialed);
        connections.add(c);
        if (closed || !c.approved()) {
            c.close();
            throw new IOException(closed ? "transport closed" : "Unapproved member certificate");
        }
        c.start();
        if (watched.compareAndSet(false, true)) {
            Thread.ofVirtual().name("legio-write-watch-" + port()).start(this::watchWrites);
        }
        return c;
    }

    /** Closes the connections whose write has not advanced for the write timeout. */
    private void watchWrites() {
        long limit = writeTimeout.toNanos();
        Duration pause = Duration.ofNanos(Math.max(TimeUnit.MILLISECONDS.toNanos(10), limit / 4));
        try {
            while (!closed) {
                Thread.sleep(pause);
                for (Connection c : connections) {
                    if (c.writer.stalledFor() > limit) {
                        // On its own thread: closing runs the callbacks of the requests it fails.
                        Thread.ofVirtual().start(c::closeStalled);
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Reads a frame body of {@code length} bytes. Memory grows with the bytes received, never with
     * the length announced: a peer that announces 64 MiB and sends 20 bytes costs at most {@link
     * #READ_STEP}.
     */
    static byte[] readBody(DataInputStream in, int length) throws IOException {
        byte[] body = new byte[Math.min(length, READ_STEP)];
        int read = 0;
        while (true) {
            in.readFully(body, read, body.length - read);
            read = body.length;
            if (read == length) {
                return body;
            }
            body = Arrays.copyOf(body, (int) Math.min(length, 2L * read));
        }
    }

    static boolean adaptiveWrites(String os, boolean tls) {
        return "Linux".equals(os) && !tls;
    }

    /** Updated only on successful outbound connection setup, never on a reused connection. */
    static final class DialHistory {
        private static final int LIMIT = 1024;
        private final LinkedHashSet<Address> recent = new LinkedHashSet<>();
        private volatile long reconnects;
        private boolean closed;

        synchronized void connected(Address peer) {
            if (closed) return;
            if (recent.contains(peer)) reconnects++;
            recent.addLast(peer);
            if (recent.size() > LIMIT) recent.removeFirst();
        }

        long reconnects() {
            return reconnects;
        }

        synchronized void close() {
            closed = true;
            recent.clear();
        }
    }

    public TcpLinkStats linkStats(Address address) {
        Connection link = outbound.get(address);
        return link == null ? new TcpLinkStats(0, System.nanoTime(), 0, 0, 0, 0, -1) : link.sample();
    }

    /** Reuse the request future for timing. No extra completion stage or timer per request. */
    private static final class Pending extends CompletableFuture<byte[]> {
        final long started = System.nanoTime();
        final int requestBytes;

        Pending(int requestBytes) {
            this.requestBytes = requestBytes;
        }
    }

    private final class Connection {
        private final long connectionId = connectionIds.incrementAndGet();
        private long completed, sent, received, nanos, lastResponse;

        private synchronized void record(int requestBytes, int responseBytes, long elapsed, long now) {
            completed++;
            sent += requestBytes;
            received += responseBytes;
            nanos += elapsed;
            lastResponse = now;
        }

        private synchronized TcpLinkStats sample() {
            long now = System.nanoTime();
            return new TcpLinkStats(
                    connectionId,
                    now,
                    completed,
                    sent,
                    received,
                    nanos,
                    completed == 0 ? -1 : TimeUnit.NANOSECONDS.toMillis(now - lastResponse));
        }

        private final PeerHandshake.Session session;
        private final Socket socket;
        private final Address peer;
        /** {@link System#nanoTime()} before the handshake of a link this node opened. */
        private final long dialed;

        private final DataInputStream in;
        private final FrameWriter writer;
        private final ConcurrentHashMap<Long, Pending> pending = new ConcurrentHashMap<>();
        private final Thread reader;
        private final Thread sender;
        private final Thread isolatedSender;
        private volatile boolean writersStarted;
        private volatile boolean open = true;
        /** Replaced by another link: closes once {@link #pending} is empty. */
        private volatile boolean retired;
        /** Requests of the peer read and not answered yet. */
        private final AtomicInteger serving = new AtomicInteger();

        private final byte version;
        private final String fingerprint;

        private boolean approved() {
            return directory == null || directory.allows(fingerprint);
        }

        Connection(PeerHandshake.Session session, Address peer, long dialed) throws IOException {
            this.session = session;
            this.dialed = dialed;
            this.version = session.version();
            this.socket = session.socket();
            this.fingerprint = directory == null ? null : directory.fingerprint((SSLSocket) socket);
            this.peer = peer;
            this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024));
            boolean adaptive = adaptiveWrites(System.getProperty("os.name"), session.raw() != socket);
            this.writer =
                    new FrameWriter(new BufferedOutputStream(socket.getOutputStream(), 64 * 1024), version, adaptive);
            this.isolatedSender = adaptive
                    ? Thread.ofVirtual().name("legio-single-" + describe()).unstarted(this::writeLoop)
                    : null;
            this.reader = Thread.ofPlatform()
                    .daemon()
                    .name("legio-conn-" + describe())
                    .unstarted(this::readLoop);
            this.sender = Thread.ofPlatform()
                    .daemon()
                    .name("legio-send-" + describe())
                    .unstarted(this::writeLoop);
        }

        void start() {
            if (isolatedSender != null) isolatedSender.start();
            sender.start();
            writersStarted = true;
            reader.start();
        }

        CompletableFuture<byte[]> request(byte[] payload, Duration timeout) {
            if (!approved()) return CompletableFuture.failedFuture(new IOException("Member authorization expired"));
            if (tooLarge(payload)) {
                // Refused here rather than by the peer, which would drop the connection.
                return CompletableFuture.failedFuture(new IOException("Message of " + payload.length
                        + " bytes exceeds the transport limit of " + maxPayload + " bytes (maxMessageBytes)"));
            }
            long id = ids.incrementAndGet();
            Pending future = new Pending(payload.length);
            pending.put(id, future);
            if (retired) {
                // Replaced since the caller picked it. Nothing was written: the new link takes the request.
                pending.remove(id);
                closeIfAnswered();
                return TcpTransport.this.request(peer, payload, timeout);
            }
            future.orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS).whenComplete((r, e) -> {
                pending.remove(id);
                closeIfAnswered();
            });
            try {
                writer.write(id, REQUEST, payload);
            } catch (IOException e) {
                close();
                // The writer refused the frame: the peer certainly never gets it.
                ConnectException notSent = notSent(peer, e);
                future.completeExceptionally(notSent); // ends its timer
                return CompletableFuture.failedFuture(notSent);
            }
            return future;
        }

        /** Takes no new request, and closes as soon as the requests in progress are over. */
        void retire() {
            retired = true;
            closeIfAnswered();
        }

        /**
         * A request registers in {@link #pending}, then reads {@link #retired}; retiring does the
         * opposite. So either this sees the request, or the request sees that it must go elsewhere. The
         * enumeration never misses an entry registered before it starts, unlike {@code isEmpty()}, which
         * adds up counters that move.
         */
        private void closeIfAnswered() {
            if (retired && !pending.keys().hasMoreElements()) {
                close();
            }
        }

        private void writeLoop() {
            try {
                writer.run(Thread.currentThread() == isolatedSender);
            } catch (IOException e) {
                if (open && !closed) {
                    LOG.log(
                            System.Logger.Level.DEBUG,
                            () -> "Connection " + describe() + " closed: "
                                    + e.getClass().getSimpleName());
                }
                close();
            }
        }

        /** Waits until the frames handed over before {@link FrameWriter#finish} are written. */
        void awaitWritten(long deadline) {
            // close() can see this connection while start() is still in progress. A platform
            // thread can report isAlive() before join(Duration) accepts it. Until both writers
            // have started, neither the reader nor an outbound caller can have queued a frame.
            if (!writersStarted) return;
            awaitWritten(sender, deadline);
            if (isolatedSender != null) awaitWritten(isolatedSender, deadline);
        }

        private void awaitWritten(Thread sender, long deadline) {
            if (!sender.isAlive() || sender == Thread.currentThread()) {
                return;
            }
            try {
                sender.join(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        void closeStalled() {
            close(true);
        }

        private boolean tooLarge(byte[] body) {
            return body.length > maxPayload;
        }

        void readLoop() {
            try {
                while (open) {
                    int length = in.readInt();
                    int header = FrameVersion.headerSize(version);
                    if (length < header || length - header > maxPayload) {
                        // Refused before anything is allocated for it.
                        throw new IOException("bad frame length " + length + " (at most " + maxPayload
                                + " bytes of payload, maxMessageBytes)");
                    }
                    long id = in.readLong();
                    byte kind = in.readByte();
                    FrameVersion.check(version, in);
                    byte[] body = readBody(in, length - header);
                    if (!approved()) throw new IOException("Member authorization expired");
                    if (kind == RESPONSE) {
                        Pending f = pending.remove(id);
                        if (f != null) {
                            // Application callbacks can run synchronously inside complete().
                            long now = System.nanoTime();
                            long elapsed = now - f.started;
                            if (f.complete(body)) {
                                requestNanos.add(elapsed);
                                responses.increment();
                                record(f.requestBytes, body.length, elapsed, now);
                            }
                        }
                    } else {
                        serving.incrementAndGet();
                        Thread.ofVirtual().start(() -> {
                            try {
                                serve(id, body);
                            } finally {
                                serving.decrementAndGet();
                            }
                        });
                    }
                }
            } catch (OutOfMemoryError e) {
                // A frame larger than the free heap: drop this connection, not the node.
                LOG.log(System.Logger.Level.WARNING, "Connection " + describe() + " closed: no heap for a frame", e);
            } catch (IOException e) {
                if (open && !closed) {
                    LOG.log(
                            e instanceof HandshakeException ? System.Logger.Level.WARNING : System.Logger.Level.DEBUG,
                            () -> "Connection " + describe() + " closed: "
                                    + e.getClass().getSimpleName());
                }
            } finally {
                close();
            }
        }

        private void serve(long id, byte[] request) {
            byte[] response;
            try {
                response = handler.handle(request);
            } catch (RuntimeException | OutOfMemoryError e) {
                // The handler contract forbids this; dropping the connection fails the caller fast.
                // Out of memory for one request: that request fails, the node goes on.
                LOG.log(System.Logger.Level.WARNING, "Request handler failed", e);
                close();
                return;
            }
            if (tooLarge(response)) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Response of " + response.length + " bytes to " + describe()
                                + " exceeds the transport limit of " + maxPayload
                                + " bytes (maxMessageBytes); closing the connection");
                close();
                return;
            }
            try {
                if (!approved()) throw new IOException("Member authorization expired");
                writer.write(id, RESPONSE, response);
            } catch (IOException e) {
                close();
            }
        }

        void close() {
            close(false);
        }

        private void close(boolean stalled) {
            // The watchdog, reader and sender can race. Only the winner owns the close.
            synchronized (this) {
                if (!open || (stalled && writer.stalledFor() <= writeTimeout.toNanos())) {
                    return;
                }
                open = false;
            }
            if (stalled) {
                stalledWriteClosures.incrementAndGet();
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Connection " + describe() + " closed: a write made no progress for " + writeTimeout);
            }
            writer.stop();
            try {
                if (sender.isAlive() && sender != Thread.currentThread()) {
                    // A write may be in progress, or stuck: closing the TLS socket would wait for
                    // it. Closing the TCP socket under it makes that write fail.
                    session.raw().close();
                }
                session.close();
            } catch (IOException ignored) {
                // closing anyway
            }
            connections.remove(this);
            if (peer != null) {
                outbound.remove(peer, this);
            }
            IOException closedError = new IOException("connection to " + describe() + " closed");
            pending.values().forEach(f -> f.completeExceptionally(closedError));
            pending.clear();
        }

        private String describe() {
            return peer != null ? peer.toString() : String.valueOf(socket.getRemoteSocketAddress());
        }
    }
}
