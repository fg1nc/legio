package io.fginc.legio.server;

import io.fginc.legio.LegioNode;
import io.fginc.legio.LegioConfig;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/// Measure a loopback HTTP workload with the same server and data in all three modes.
/// The open mode issues the two dashboard requests every two seconds on the same thread
/// as the workload, so polling time counts towards the cost. No browser rendering here.
public final class ObservatoryProbe {
    private static int port() throws Exception {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void send(HttpClient client, HttpRequest request, int expected) throws Exception {
        var response = client.send(request, HttpResponse.BodyHandlers.discarding());
        if (response.statusCode() != expected) throw new IllegalStateException(request + " HTTP " + response.statusCode());
    }

    private static long cpu() {
        return ProcessHandle.current().info().totalCpuDuration().map(Duration::toNanos).orElse(-1L);
    }

    private static void run(HttpClient client, String url, String mode, int seconds) throws Exception {
        URI entry = URI.create(url + "/v1/maps/demo/entries/k");
        Duration timeout = Duration.ofSeconds(5);
        var read = HttpRequest.newBuilder(entry).timeout(timeout).build();
        var write = HttpRequest.newBuilder(entry).timeout(timeout).PUT(HttpRequest.BodyPublishers.ofString("v")).build();
        var info = HttpRequest.newBuilder(URI.create(url + "/info?shared=true")).timeout(timeout).build();
        var metrics = HttpRequest.newBuilder(URI.create(url + "/api/observatory")).timeout(timeout).build();
        var traffic = HttpRequest.newBuilder(URI.create(url + "/api/observatory/traffic")).timeout(timeout).build();
        long[] samples = new long[1000000];
        long cpuStart = cpu(), start = System.nanoTime(), next = start;
        int n = 0, polls = 0;
        while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(seconds)) {
            if (mode.equals("open") && System.nanoTime() >= next) {
                send(client, info, 200);
                send(client, metrics, 200);
                send(client, traffic, 200);
                next += TimeUnit.SECONDS.toNanos(2);
                polls++;
            }
            boolean put = (n & 3) == 0;
            long before = System.nanoTime();
            send(client, put ? write : read, 200);
            samples[n++ % samples.length] = System.nanoTime() - before;
        }
        long elapsed = System.nanoTime() - start;
        long cpuEnd = cpu();
        int count = Math.min(n, samples.length);
        Arrays.sort(samples, 0, count);
        System.out.printf(Locale.ROOT, "%s,%d,%d,%.2f,%.2f,%.2f%n", mode, n, polls,
                1e9 * n / elapsed, samples[(count * 99 - 1) / 100] / 1000.0,
                cpuStart < 0 || cpuEnd < 0 ? Double.NaN : (cpuEnd - cpuStart) / 1000.0 / n);
    }

    public static void main(String[] args) throws Exception {
        int seconds = args.length == 0 ? 6 : Integer.parseInt(args[0]);
        if (seconds < 1 || seconds > 300) throw new IllegalArgumentException("Expected 1 to 300 seconds");
        try (var node = LegioNode.start(LegioConfig.builder().clusterName("obs-" + UUID.randomUUID())
                        .bindAddress("127.0.0.1").publicAddress("127.0.0.1").port(port())
                        .multicast(false).persistIdentity(false).banner(false).build());
                var api = HttpApi.local(node);
                var off = HttpApi.local(node, HttpSecurity.NONE, false);
                var client = HttpClient.newHttpClient()) {
            String url = "http://127.0.0.1:" + api.port();
            // Creation returns 201, subsequent replacements return the previous value with 200.
            send(client, HttpRequest.newBuilder(URI.create(url + "/v1/maps/demo/entries/k"))
                    .timeout(Duration.ofSeconds(5)).PUT(HttpRequest.BodyPublishers.ofString("v")).build(), 201);
            System.out.println("mode,operations,polls,ops_s,p99_us,process_cpu_us_op");
            run(client, url, "warmup", 4);
            String disabled = "http://127.0.0.1:" + off.port();
            run(client, disabled, "warmup", 4);
            for (String mode : new String[] {"off", "closed", "open", "open", "closed", "off"})
                run(client, mode.equals("off") ? disabled : url, mode, seconds);
        }
    }
}
