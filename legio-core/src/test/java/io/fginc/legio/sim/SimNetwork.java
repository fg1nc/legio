package io.fginc.legio.sim;

import io.fginc.legio.internal.net.ClusterProtocol;
import io.fginc.legio.internal.net.ConnectionRefusedException;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Discovery;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import io.fginc.legio.spi.TransportFactory;
import java.io.IOException;
import java.net.BindException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.random.RandomGenerator;

/**
 * An in-memory network between the nodes of a simulation, run by its {@link SimScheduler}. Each
 * message takes a random latency, may be lost, and does not cross a cut link. Hosts are plain
 * names; a node listens on {@code host:port} like a TCP node.
 *
 * <p>Faults are the test's to decide: {@link #partition}, {@link #isolate}, {@link #heal},
 * {@link #lossRate}, {@link #latency}. A message is checked when it arrives, so a cut also drops
 * what was in flight. A request that gets no answer fails with a {@link TimeoutException} after its
 * timeout; a request to an address nobody listens on fails at once with a {@link
 * ConnectionRefusedException},
 * as a refused TCP connection would.
 */
public final class SimNetwork {

    private Consumer<byte[]> observer;
    private UnaryOperator<byte[]> rewriter;
    private Consumer<byte[]> answerObserver;
    private java.util.function.Predicate<byte[]> droppedAnswers;

    /** Drop selected replies after the handler has committed, before the sender sees a response. */
    void dropAnswers(java.util.function.Predicate<byte[]> which) {
        droppedAnswers = which;
    }

    private java.util.function.BiPredicate<String, byte[]> dropped;

    /**
     * Loses every request for which {@code which} holds, given the sending host and the encoded
     * request: a one-way fault on one kind of message. {@code null} loses none again.
     */
    public void dropRequests(java.util.function.BiPredicate<String, byte[]> which) {
        dropped = which;
    }

    /** Observe outgoing wire requests without changing the order of simulation events. */
    void observeRequests(Consumer<byte[]> listener) {
        observer = listener;
    }

    /** Sends what {@code rewriter} returns in place of every request; {@code null} sends them as they are again. */
    void rewriteRequests(UnaryOperator<byte[]> rewriter) {
        this.rewriter = rewriter;
    }

    /** Observe the answers members send back, as they leave, without changing the order of simulation events. */
    void observeAnswers(Consumer<byte[]> listener) {
        answerObserver = listener;
    }

    private record Link(String a, String b) {
        static Link of(String x, String y) {
            return x.compareTo(y) <= 0 ? new Link(x, y) : new Link(y, x);
        }
    }

    private final SimScheduler scheduler;
    private final RandomGenerator random;
    private final Map<Address, Endpoint> listening = new LinkedHashMap<>();
    private final Set<Link> cut = new HashSet<>();
    private final Set<String> isolated = new HashSet<>();
    private final Set<String> refused = new HashSet<>();
    private final Map<String, Byte> protocols = new HashMap<>();
    private long minLatency = Duration.ofMillis(1).dividedBy(10).toNanos();
    private long maxLatency = Duration.ofMillis(2).toNanos();
    private double lossRate;
    private long bytesPerSecond; // 0: no limit
    /** Per one-way link with a bandwidth: when it finishes sending what it was given so far. */
    private final Map<String, Long> busyUntil = new HashMap<>();

    SimNetwork(SimScheduler scheduler, RandomGenerator random) {
        this.scheduler = scheduler;
        this.random = random;
    }

    /** One-way delay of each message, drawn uniformly in {@code [min, max]}. Default 0.1 to 2 ms, a LAN. */
    public void latency(Duration min, Duration max) {
        if (min.isNegative() || max.compareTo(min) < 0) {
            throw new IllegalArgumentException("latency range " + min + ".." + max);
        }
        minLatency = min.toNanos();
        maxLatency = max.toNanos();
    }

    /** Share of messages lost, requests and responses alike, from 0 (default) to 1. */
    public void lossRate(double rate) {
        if (rate < 0 || rate > 1) {
            throw new IllegalArgumentException("loss rate " + rate);
        }
        lossRate = rate;
    }

    /**
     * Bytes per second each one-way link between two hosts carries, 0 (default) for no limit: a
     * message then also waits for those sent before it on that link, and takes its size divided by
     * the bandwidth on top of the latency.
     */
    public void bandwidth(long bytesPerSecond) {
        if (bytesPerSecond < 0) {
            throw new IllegalArgumentException("bandwidth " + bytesPerSecond);
        }
        this.bytesPerSecond = bytesPerSecond;
    }

    /** Latency of a message of {@code size} bytes from {@code from} to {@code to}, queued behind earlier ones. */
    private Duration delay(String from, String to, int size) {
        Duration latency = latency();
        if (bytesPerSecond == 0 || from.equals(to)) {
            return latency;
        }
        long now = scheduler.elapsed().toNanos();
        long transmit = size * 1_000_000_000L / bytesPerSecond;
        long start = Math.max(now, busyUntil.getOrDefault(from + ">" + to, now));
        busyUntil.put(from + ">" + to, start + transmit);
        return Duration.ofNanos(start + transmit - now).plus(latency);
    }

    /** Cuts every link between a host of {@code side} and a host of {@code other}; adds to earlier cuts. */
    public void partition(Collection<String> side, Collection<String> other) {
        for (String a : side) {
            for (String b : other) {
                if (!a.equals(b)) {
                    cut.add(Link.of(a, b));
                }
            }
        }
    }

    /** Cuts {@code host} from every other host, present and future. */
    public void isolate(String host) {
        isolated.add(host);
    }

    /** Requests from {@code from} to {@code to} are refused, as by a firewall that rejects them; the other way passes. */
    public void refuse(String from, String to) {
        refused.add(from + ">" + to);
    }

    /**
     * The cluster protocol of the node that will start on {@code host}, {@link ClusterProtocol#NUMBER} by
     * default. Two hosts with different ones refuse each other as over TCP.
     */
    public void protocol(String host, byte number) {
        protocols.put(host, number);
    }

    private byte protocol(String host) {
        return protocols.getOrDefault(host, ClusterProtocol.NUMBER);
    }

    /** Restores every link cut by {@link #partition} and {@link #isolate}, or closed by {@link #refuse}. */
    public void heal() {
        cut.clear();
        isolated.clear();
        refused.clear();
    }

    /** True when messages pass between the two hosts. */
    public boolean connected(String a, String b) {
        return a.equals(b) || (!isolated.contains(a) && !isolated.contains(b) && !cut.contains(Link.of(a, b)));
    }

    /** Opens transports whose tasks run in {@code group}: give it to the node running in that group. */
    public TransportFactory transports(SimScheduler.Group group) {
        return settings -> bind(group, settings);
    }

    /** Every address listened on, in the order they were bound: what multicast would find. */
    public Discovery discovery() {
        return () -> List.copyOf(listening.keySet());
    }

    private Endpoint bind(SimScheduler.Group group, TransportFactory.Settings settings) throws IOException {
        String host = settings.bindAddress();
        int last = settings.autoIncrement() ? settings.port() + 100 : settings.port();
        for (int port = settings.port(); port <= last; port++) {
            Address address = new Address(host, port);
            if (!listening.containsKey(address)) {
                Endpoint endpoint = new Endpoint(group, address);
                listening.put(address, endpoint);
                return endpoint;
            }
        }
        throw new BindException(host + ":" + settings.port() + " is taken");
    }

    private Duration latency() {
        long spread = maxLatency - minLatency;
        return Duration.ofNanos(minLatency + (spread == 0 ? 0 : random.nextLong(spread + 1)));
    }

    private boolean lost() {
        return lossRate > 0 && random.nextDouble() < lossRate;
    }

    private static String describe(byte[] payload) {
        String type = payload.length >= 2 ? "#" + (((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF)) : "#?";
        return type + "/" + Integer.toHexString(Arrays.hashCode(payload));
    }

    /** Carries one request from {@code from} to {@code to}, and its response back. */
    private void deliver(Endpoint from, Address to, byte[] request, CompletableFuture<byte[]> response) {
        byte[] payload = rewriter == null ? request : rewriter.apply(request);
        if (observer != null) observer.accept(payload);
        String what = describe(payload) + " " + from.address + " > " + to;
        scheduler.at(null, delay(from.address.host(), to.host(), payload.length), "send " + what, () -> {
            if (!connected(from.address.host(), to.host())
                    || (dropped != null && dropped.test(from.address.host(), payload))
                    || lost()) {
                return;
            }
            Endpoint target = listening.get(to);
            if (target == null || refused.contains(from.address.host() + ">" + to.host())) {
                scheduler.at(
                        from.group,
                        latency(),
                        "refused " + what,
                        () -> response.completeExceptionally(new ConnectionRefusedException(to)));
                return;
            }
            if (protocol(from.address.host()) != protocol(to.host())) {
                scheduler.at(
                        from.group,
                        latency(),
                        "other version " + what,
                        () -> response.completeExceptionally(
                                ClusterProtocol.refusal(to.toString(), protocol(to.host()))));
                return;
            }
            target.serve("serve " + what, payload, answer -> {
                if (from.closed || !connected(from.address.host(), to.host()) || lost()) {
                    return;
                }
                if (answerObserver != null) answerObserver.accept(answer);
                if (droppedAnswers != null && droppedAnswers.test(answer)) return;
                scheduler.at(
                        from.group,
                        delay(to.host(), from.address.host(), answer.length),
                        "answer " + what,
                        () -> response.complete(answer));
            });
        });
    }

    /** A node's transport. */
    private final class Endpoint implements Transport {
        private final SimScheduler.Group group;
        private final Address address;
        private final Set<CompletableFuture<byte[]>> pending = new LinkedHashSet<>();
        private final List<Runnable> beforeStart = new ArrayList<>();
        private RequestHandler handler;
        private boolean closed;

        Endpoint(SimScheduler.Group group, Address address) {
            this.group = group;
            this.address = address;
        }

        @Override
        public int port() {
            return address.port();
        }

        @Override
        public void start(RequestHandler requestHandler) {
            handler = requestHandler;
            beforeStart.forEach(Runnable::run);
            beforeStart.clear();
        }

        @Override
        public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
            if (closed) {
                return CompletableFuture.failedFuture(new IOException("transport closed"));
            }
            CompletableFuture<byte[]> response = new CompletableFuture<>();
            pending.add(response);
            // A cancelled expiry stays queued until its time: it must not keep the answer alive.
            java.util.concurrent.atomic.AtomicReference<CompletableFuture<byte[]>> waiting =
                    new java.util.concurrent.atomic.AtomicReference<>(response);
            SimScheduler.Event expiry = scheduler.at(group, timeout, "expire " + describe(payload) + " > " + to, () -> {
                CompletableFuture<byte[]> still = waiting.get();
                if (still != null) {
                    still.completeExceptionally(new TimeoutException("no answer from " + to + " within " + timeout));
                }
            });
            response.whenComplete((r, e) -> {
                pending.remove(response);
                expiry.cancelled = true;
                waiting.set(null);
            });
            deliver(this, to, payload, response);
            return response;
        }

        /** Runs the handler in a task of this node; requests that arrive before {@link #start} wait for it. */
        void serve(String label, byte[] payload, Consumer<byte[]> reply) {
            if (closed) {
                return;
            }
            if (handler == null) {
                beforeStart.add(() -> serve(label, payload, reply));
                return;
            }
            group.execute(label, () -> reply.accept(handler.handle(payload)));
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            listening.remove(address, this);
            IOException error = new IOException("transport closed");
            List.copyOf(pending).forEach(f -> f.completeExceptionally(error));
        }
    }
}
