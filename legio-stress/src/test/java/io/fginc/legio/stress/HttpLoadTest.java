package io.fginc.legio.stress;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The requests of the bench against a small HTTP server that answers like {@code legio-server}. */
class HttpLoadTest {
    private final Map<String, byte[]> entries = new ConcurrentHashMap<>();
    private final AtomicInteger reading = new AtomicInteger();
    private final AtomicInteger mostReading = new AtomicInteger();
    private volatile int forcedStatus;
    private volatile Duration readTime = Duration.ZERO;
    private ExecutorService handlers;
    private HttpServer server;
    private String url;

    @BeforeEach
    void start() throws IOException {
        handlers = Executors.newVirtualThreadPerTaskExecutor();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(handlers);
        server.createContext("/", this::answer);
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        server.stop(0);
        handlers.shutdownNow();
    }

    private void answer(HttpExchange exchange) throws IOException {
        try (exchange) {
            byte[] body = exchange.getRequestBody().readAllBytes();
            String path = exchange.getRequestURI().getPath();
            if (forcedStatus != 0) {
                exchange.sendResponseHeaders(forcedStatus, -1);
            } else if (exchange.getRequestMethod().equals("PUT")) {
                exchange.sendResponseHeaders(entries.put(path, body) == null ? 201 : 200, -1);
            } else {
                mostReading.accumulateAndGet(reading.incrementAndGet(), Math::max);
                try {
                    Thread.sleep(readTime);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    reading.decrementAndGet();
                }
                byte[] value = entries.get(path);
                exchange.sendResponseHeaders(value == null ? 404 : 200, value == null ? -1 : value.length);
                if (value != null) exchange.getResponseBody().write(value);
            }
        }
    }

    @Test
    void aSetSucceedsOnANewKeyAndOnAnExistingOne() throws Exception {
        try (var api = new Api(null, Duration.ofSeconds(10))) {
            var workload = new Workload(api, () -> List.of(new Node(1, 1, url)), 1, 16, 16, Workload.mix(List.of()));
            var random = new SplittableRandom(1);
            assertTrue(workload.run(Workload.Op.SET, 0, 0, random), "201, new key");
            assertTrue(workload.run(Workload.Op.SET, 0, 1, random), "200, previous value");
            forcedStatus = 503;
            assertFalse(workload.run(Workload.Op.SET, 0, 2, random));
        }
    }

    @Test
    void theFinalReadsAreBoundedAndMissNothing() throws Exception {
        try (var api = new Api(null, Duration.ofSeconds(10));
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var witnesses = new Witnesses(api, () -> List.of(new Node(1, 1, url)), null, 0);
            // One writer, or its last read would add to the final reads of another.
            witnesses.start(pool, 1);
            while (entries.size() < 1000) Thread.sleep(5);
            witnesses.stop();
            readTime = Duration.ofMillis(5);
            var report = witnesses.verify(pool, url);
            assertTrue(report.valid(), report.toString());
            assertTrue(report.acknowledged() >= 1000, report.toString());
            assertTrue(mostReading.get() > 1 && mostReading.get() <= Witnesses.FINAL_READS, "at once: " + mostReading);
        }
    }
}
