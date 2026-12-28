package io.fginc.legio.examples.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Partitioning;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.server.HttpApi;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Following dataset jobs: {@code Datasets.jobs()} lists the jobs of the whole cluster, from any
 * member, with their stages and how many tasks each member ran; the web console shows the same
 * list in its Datasets tab, from {@code GET /api/datasets/jobs}.
 *
 * <p>What you should see: a two-stage job seen from a data member while its second stage runs, then
 * done, each stage complete and its tasks spread over the three workers; a job that fails, with
 * its error; the same jobs as JSON from the console's API.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=dataset-jobs}.
 */
public final class DatasetJobsDemo {

    private static final int NUMBERS = 200_000;
    private static final int KEYS = 8;

    private DatasetJobsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("dataset-jobs");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode data1 = cluster.start(0);
            LegioNode data2 = cluster.start(1);
            LegioNode app = cluster.start(2, config -> config.liteMember(true));
            cluster.awaitMembers(3, data1, data2, app);
            Map<String, String> names = Map.of(
                    data1.localMember().uuid(), "data1",
                    data2.localMember().uuid(), "data2",
                    app.localMember().uuid(), "app");

            out.step("a two-stage job submitted by the application, its second stage slow");
            DatasetJob.Handle<Map<Long, Long>> counts = Datasets.on(app)
                    .range(0, NUMBERS, 6)
                    .toKeyed(n -> n % KEYS, n -> 1L)
                    .reduceByKey(Long::sum, Partitioning.hash(4))
                    .mapValues(DatasetJobsDemo::slowly)
                    .collectAsMapTracked();
            DatasetJob running = awaitJob(
                    data1,
                    j -> j.id().equals(counts.id())
                            && j.status() == DatasetJob.Status.RUNNING
                            && j.stages().getFirst().complete());
            out.println("  seen from data1 while it runs:");
            print(out, running, names);
            Expect.that(running.submitter().equals(app.localMember().uuid()), "submitted by the application");
            Expect.that(running.done() < running.tasks(), "not every task done yet");

            Map<Long, Long> result = counts.result().get(30, TimeUnit.SECONDS);
            Expect.that(
                    result.size() == KEYS && result.values().stream().allMatch(n -> n == NUMBERS / KEYS),
                    "every number counted once");
            DatasetJob done = Datasets.on(data2).job(counts.id()).orElseThrow();
            Expect.that(done.status() == DatasetJob.Status.SUCCEEDED, "tracked job succeeded");
            out.println("  seen from data2 once done:");
            print(out, done, names);
            Expect.that(done.stages().stream().allMatch(DatasetJob.Stage::complete), "every stage complete");
            Expect.that(
                    done.stages().stream()
                            .anyMatch(s -> s.doneBy().keySet().stream()
                                    .anyMatch(m ->
                                            m.uuid().equals(app.localMember().uuid()))),
                    "the lite executor participated");

            out.step("a job that fails stays listed with its error");
            try {
                Datasets.on(app).range(0, 100, 2).map(DatasetJobsDemo::noSevens).count();
                Expect.that(false, "the job fails");
            } catch (RuntimeException e) {
                out.println("  the action threw " + e.getClass().getSimpleName());
            }
            DatasetJob failed = awaitJob(data1, j -> j.status() == DatasetJob.Status.FAILED);
            print(out, failed, names);
            Expect.that(failed.error().contains("no sevens"), "the error is kept");

            out.step("the same list from the web console's API");
            try (var api = HttpApi.local(data1)) {
                HttpResponse<String> response = HttpClient.newHttpClient()
                        .send(
                                HttpRequest.newBuilder(
                                                URI.create("http://127.0.0.1:" + api.port() + "/api/datasets/jobs"))
                                        .timeout(Duration.ofSeconds(5))
                                        .build(),
                                HttpResponse.BodyHandlers.ofString());
                String body = response.body();
                out.printf("  GET /api/datasets/jobs: %d, %d bytes", response.statusCode(), body.length());
                out.println("  " + (body.length() > 160 ? body.substring(0, 160) + "…" : body));
                Expect.that(response.statusCode() == 200, "200");
                Expect.that(
                        body.contains("\"id\":\"" + done.id() + "\"") && body.contains("\"status\":\"FAILED\""),
                        "both jobs listed");
                var tracked = Datasets.on(app).range(0, 20, 2).countTracked();
                Expect.that(tracked.result().join() == 20L, "count result");
                out.println("Count job " + tracked.id());
            }
        }
    }

    private static void print(DemoOutput out, DatasetJob job, Map<String, String> names) {
        out.printf(
                "    job %s %s, submitted by %s, coordinated by %s: %d/%d tasks",
                job.id(),
                job.status(),
                names.getOrDefault(job.submitter(), job.submitter()),
                names.getOrDefault(job.coordinator(), job.coordinator()),
                job.done(),
                job.tasks());
        for (DatasetJob.Stage stage : job.stages()) {
            String by = stage.doneBy().entrySet().stream()
                    .map(e -> names.getOrDefault(e.getKey().uuid(), e.getKey().uuid()) + " " + e.getValue())
                    .sorted()
                    .collect(Collectors.joining(", "));
            out.printf(
                    "      stage %d  %-45s %d/%d%s",
                    stage.id(), stage.description(), stage.done(), stage.tasks(), by.isEmpty() ? "" : "  (" + by + ")");
        }
        if (job.error() != null) {
            out.println("      error: " + job.error().lines().findFirst().orElse(""));
        }
    }

    private static DatasetJob awaitJob(LegioNode node, java.util.function.Predicate<DatasetJob> wanted)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            List<DatasetJob> jobs = Datasets.on(node).jobs();
            for (DatasetJob job : jobs) {
                if (wanted.test(job)) {
                    return job;
                }
            }
            Thread.sleep(50);
        }
        throw new IllegalStateException("no such job in " + Datasets.on(node).jobs());
    }

    /** A slow function: a quarter of a second per key. */
    private static Long slowly(Long count) {
        try {
            Thread.sleep(250);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return count;
    }

    private static long noSevens(long n) {
        if (n == 7) {
            throw new IllegalStateException("no sevens");
        }
        return n;
    }
}
