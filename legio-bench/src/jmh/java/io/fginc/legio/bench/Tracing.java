package io.fginc.legio.bench;

import com.sun.net.httpserver.HttpServer;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.otlp.OtlpProvider;
import io.fginc.legio.reports.spi.Telemetry;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.*;

/**
 * What the traces of legio-otlp add to a local map operation, the shortest there is, for the thread that
 * calls it: {@code -p traces=off,1%,all}. The destination answers at once, in the same process.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
public class Tracing {
    @Param({"off", "1%", "all"})
    public String traces;

    private HttpServer destination;
    private Telemetry telemetry;
    private LegioNode node;
    private LegioMap<Integer, byte[]> map;
    private final byte[] value = new byte[100];

    @State(Scope.Thread)
    public static class Key {
        private int next;

        int next() {
            return next++ & 15;
        }
    }

    @Setup
    public void setup() throws Exception {
        destination = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        destination.createContext("/", exchange -> {
            exchange.getRequestBody().transferTo(OutputStream.nullOutputStream());
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        destination.start();
        int port;
        try (var socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        var config = LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .persistIdentity(false)
                .banner(false)
                .multicast(false)
                .bindAddress("127.0.0.1")
                .port(port);
        if (!traces.equals("off")) {
            var environment = new HashMap<>(Map.of(
                    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                    "http://127.0.0.1:" + destination.getAddress().getPort() + "/v1/traces"));
            if (traces.equals("all")) environment.put("OTEL_TRACES_SAMPLER", "always_on");
            telemetry = new OtlpProvider().start(environment).orElseThrow();
            config.mapTracer(telemetry.mapTracer().orElseThrow());
        }
        node = LegioNode.start(config.build());
        if (telemetry != null) telemetry.joined(node);
        map = node.memberMap("data");
        for (int i = 0; i < 16; i++) map.set(i, value);
    }

    @TearDown
    public void stop() {
        node.close();
        if (telemetry != null) telemetry.close();
        destination.stop(0);
    }

    @Benchmark
    public byte[] get(Key key) {
        return map.get(key.next());
    }

    @Benchmark
    public void set(Key key) {
        map.set(key.next(), value);
    }
}
