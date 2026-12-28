package io.fginc.legio.chaos;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public final class Chaos {
    private Chaos() {}

    public static void main(String[] args) throws Exception {
        long millis = Duration.ofSeconds(Long.parseLong(args[1])).toMillis();
        long seed = Long.parseLong(args[2]);
        if (millis < 3000
                || !Set.of("partition", "crash", "restart", "clock", "pause").contains(args[0]))
            throw new IllegalArgumentException("crash|restart|pause|clock|partition, duration >= 3 seconds");
        System.out.println("scenario=" + args[0] + " duration=" + args[1] + " seed=" + seed);
        try (var cluster = new Cluster();
                var http = HttpClient.newHttpClient();
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            cluster.start();
            awaitCluster(http, cluster.urls);
            var active = new AtomicBoolean(true);
            List<Future<History>> clients = new ArrayList<>();
            try {
                for (int i = 0; i < 5; i++) {
                    int id = i;
                    clients.add(pool.submit(() -> exercise(http, cluster.urls, id, active)));
                }
                Thread.sleep(millis / 4);
                cluster.inject(args[0], seed, millis / 2);
                Thread.sleep(millis / 4);
            } finally {
                active.set(false);
            }
            awaitCluster(http, cluster.urls);
            Thread.sleep(2000);
            boolean valid = true;
            for (int i = 0; i < clients.size(); i++) {
                var history = clients.get(i).get();
                String key = "client" + i;
                var keys = new HashSet<String>();
                keys.add(key);
                for (var event : history.events()) if (event.write() && event.success()) keys.add(event.key());
                var checks = new ArrayList<Future<History.Event>>();
                for (String k : keys) checks.add(pool.submit(() -> request(http, cluster.urls.get(0), k, null)));
                for (var check : checks) {
                    var read = check.get();
                    history.add(read);
                    valid &= read.success();
                }
                var report = history.check();
                System.out.println(key + " " + report);
                valid &= report.valid();
            }
            if (!valid) throw new IllegalStateException("History failed or incomplete");
        }
    }

    private static History exercise(HttpClient http, List<String> urls, int id, AtomicBoolean active)
            throws InterruptedException {
        var history = new History();
        String key = "client" + id;
        for (int n = 1; active.get(); n++) {
            String value = key + "-" + n;
            // Keep a unique witness, so a later successful PUT cannot hide a lost write.
            history.add(request(http, urls.get(id), value, value));
            history.add(request(http, urls.get(id), key, value));
            history.add(request(http, urls.get((id + n) % urls.size()), key, null));
            Thread.sleep(200);
        }
        return history;
    }

    static History.Event request(HttpClient http, String url, String key, String value) throws InterruptedException {
        boolean write = value != null;
        var builder =
                HttpRequest.newBuilder(URI.create(url + "/maps/chaos/" + key)).timeout(Duration.ofSeconds(2));
        String level = System.getenv("LEGIO_CHAOS_CONSISTENCY");
        if (level != null) builder.header("X-Legio-Consistency", level);
        if (write) builder.PUT(HttpRequest.BodyPublishers.ofString(value));
        try {
            var response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();
            if (level != null
                    && !response.headers()
                            .firstValue("X-Legio-Consistency")
                            .orElse("")
                            .equals(level))
                throw new IllegalStateException("Server did not confirm the requested consistency");
            return new History.Event(
                    key,
                    write ? value : status == 404 ? null : response.body().stripTrailing(),
                    write,
                    status == 200 || (write ? status == 201 : status == 404));
        } catch (IOException e) {
            return new History.Event(key, value, write, false);
        }
    }

    static void awaitCluster(HttpClient http, List<String> urls) throws InterruptedException, IOException {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (System.nanoTime() < deadline) {
            boolean ready = true;
            for (String url : urls) {
                try {
                    var response = http.send(
                            HttpRequest.newBuilder(URI.create(url + "/members"))
                                    .timeout(Duration.ofSeconds(2))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
                    ready &= response.statusCode() == 200
                            && response.body().lines().count() == 5;
                } catch (IOException e) {
                    ready = false;
                }
                if (!ready) break;
            }
            if (ready) return;
            Thread.sleep(500);
        }
        throw new IOException("Five members did not converge");
    }
}
