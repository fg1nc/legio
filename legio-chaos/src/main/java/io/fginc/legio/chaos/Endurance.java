package io.fginc.legio.chaos;

import java.io.BufferedWriter;
import java.io.IOException;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** Long run on one cluster. Stream the evidence to disk so the heap does not grow with the run. */
public final class Endurance {
    private Endurance() {}

    public static void main(String[] args) throws Exception {
        long seconds = Long.parseLong(args[0]);
        if (seconds < 5 || seconds > 604800) throw new IllegalArgumentException("Expected 5 to 604800 seconds");
        Path dir = Files.createDirectory(Path.of(args[1]));
        try (Cluster cluster = new Cluster();
                HttpClient http = HttpClient.newHttpClient();
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            cluster.start();
            Chaos.awaitCluster(http, cluster.urls);
            sample(dir, "ready");
            long started = System.nanoTime();
            System.out.println(Instant.now() + " start seconds=" + seconds);
            List<Future<Count>> writers = new ArrayList<>();
            for (int i = 0; i < cluster.urls.size(); i++) {
                int id = i;
                writers.add(pool.submit(() -> exercise(http, cluster.urls, id, dir, started, seconds)));
            }
            try {
                while (writers.stream().anyMatch(f -> !f.isDone())) {
                    for (var writer : writers) if (writer.isDone()) writer.get();
                    long remaining = TimeUnit.SECONDS.toNanos(seconds) - (System.nanoTime() - started);
                    if (remaining <= 0) break;
                    TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MINUTES.toNanos(1)));
                    sample(dir, "load");
                }
                boolean valid = true;
                for (int i = 0; i < writers.size(); i++) {
                    Count counts = writers.get(i).get();
                    valid &= counts.ok();
                    System.out.println("load client=" + i + " " + counts);
                }
                Chaos.awaitCluster(http, cluster.urls);
                sample(dir, "converged");
                List<Future<Count>> checks = new ArrayList<>();
                for (int i = 0; i < writers.size(); i++) {
                    int id = i;
                    checks.add(pool.submit(() -> verify(http, cluster.urls.getFirst(), id, dir)));
                }
                for (int i = 0; i < writers.size(); i++) {
                    Count result = checks.get(i).get();
                    valid &= result.ok() && result.reads == writers.get(i).get().acknowledged;
                    System.out.println("final client=" + i + " " + result);
                }
                sample(dir, "verified");
                if (!valid) throw new IllegalStateException("Missing, stale or unverified witness");
            } finally {
                pool.shutdownNow();
            }
        }
        Files.writeString(dir.resolve("SUCCESS"), Instant.now().toString());
    }

    static final class Count {
        long acknowledged, refused, reads, unavailable, missing, different;

        void observe(History.Event event) {
            if (event.write()) {
                if (event.success()) acknowledged++;
                else refused++;
            } else if (!event.success()) unavailable++;
            else {
                reads++;
                if (event.value() == null) missing++;
                else if (!event.key().equals(event.value())) different++;
            }
        }

        boolean ok() {
            return reads > 0 && unavailable == 0 && missing == 0 && different == 0;
        }

        @Override
        public String toString() {
            return "acknowledged=" + acknowledged + " unsuccessfulWrites=" + refused + " reads=" + reads
                    + " unavailable=" + unavailable + " missing=" + missing + " different=" + different;
        }
    }

    private static Count exercise(HttpClient http, List<String> urls, int id, Path dir, long start, long seconds)
            throws Exception {
        Count counts = new Count();
        try (var journal = Files.newBufferedWriter(dir.resolve(id + ".tsv"));
                var confirmed = Files.newBufferedWriter(dir.resolve(id + ".acked"))) {
            for (long n = 0; System.nanoTime() - start < TimeUnit.SECONDS.toNanos(seconds); n++) {
                String key = "w" + id + "-" + n;
                var put = Chaos.request(http, urls.get(id), key, key);
                log(journal, id, put, counts);
                if (put.success()) {
                    confirmed.write(key);
                    confirmed.newLine();
                    confirmed.flush();
                    int peer = (int) ((id + 1 + n % (urls.size() - 1)) % urls.size());
                    log(journal, peer, Chaos.request(http, urls.get(peer), key, null), counts);
                }
                Thread.sleep(2000);
            }
        }
        return counts;
    }

    private static Count verify(HttpClient http, String url, int id, Path dir) throws Exception {
        Count counts = new Count();
        try (var confirmed = Files.newBufferedReader(dir.resolve(id + ".acked"));
                var journal = Files.newBufferedWriter(dir.resolve(id + "-final.tsv"))) {
            String key;
            while ((key = confirmed.readLine()) != null) {
                log(journal, 0, Chaos.request(http, url, key, null), counts);
            }
        }
        return counts;
    }

    private static void log(BufferedWriter out, int member, History.Event event, Count counts) throws IOException {
        counts.observe(event);
        out.write(Instant.now() + "\t" + member + "\t" + (event.write() ? "PUT" : "GET") + "\t" + event.key() + "\t"
                + event.success() + "\t" + (event.success() ? event.value() : "-"));
        out.newLine();
        out.flush();
    }

    private static void sample(Path dir, String phase) throws Exception {
        var cmd = new ArrayList<>(List.of("docker", "stats", "--no-stream", "--format", "{{json .}}"));
        for (int i = 1; i <= 5; i++) cmd.add(Cluster.nodeName(i));
        Path file = dir.resolve(Instant.now().toEpochMilli() + "-" + phase + ".jsonl");
        Process stats = new ProcessBuilder(cmd)
                .redirectOutput(file.toFile())
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        try {
            if (!stats.waitFor(30, TimeUnit.SECONDS)
                    || stats.exitValue() != 0
                    || Files.readAllLines(file).size() != 5) throw new IOException("Incomplete docker stats: " + file);
        } finally {
            stats.destroyForcibly();
        }
    }
}
