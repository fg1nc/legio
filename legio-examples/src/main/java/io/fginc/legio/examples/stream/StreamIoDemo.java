package io.fginc.legio.examples.stream;

import io.fginc.legio.LegioNode;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.stream.api.FileStreamSink;
import io.fginc.legio.stream.api.FileStreamSource;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.TopicStreamSource;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

/**
 * Streams that read and write outside: a Legio topic and Legio files, both ways.
 *
 * <p>What you should see: 2,000 orders published to a topic in two waves; a first stream keeps the large
 * ones and writes them to rolling files, a new file appearing whole each time the stream commits; a second
 * stream, started on the other member, watches that directory, reads each new file line by line and
 * publishes the city of each large order to a second topic, where a subscriber counts them.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=stream-io}.
 */
public final class StreamIoDemo {

    private static final int ORDERS = 2_000;
    private static final int CAPACITY = 10_000;
    private static final String[] CITIES = {"Lyon", "Paris", "Nantes", "Lille", "Brest"};

    private StreamIoDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("stream-io");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode a = cluster.start(0);
            LegioNode b = cluster.start(1);
            cluster.awaitMembers(2, a, b);

            out.step(
                    "stream 'large-orders': topic 'orders' -> amount >= 900 -> rolling files in legio:/stream-io/large");
            ReliableTopic<String> orders = a.memberTopic("orders", CAPACITY);
            LegioFiles files = LegioFiles.on(a, "stream-io");
            files.createDirectories("large");
            String directory = files.path("large").toUri().toString();
            StreamJob toFiles = Streams.on(a)
                    .from(TopicStreamSource.<String>of("orders", CAPACITY), WatermarkStrategy.none())
                    .filter(line -> Integer.parseInt(line.split(",")[2]) >= 900)
                    .to(FileStreamSink.<String>of(directory).named("orders", ".csv"))
                    .start("large-orders");
            Map<String, Integer> expected = new TreeMap<>();
            int large = 0;
            for (int wave = 0; wave < 2; wave++) {
                for (int i = wave * ORDERS / 2; i < (wave + 1) * ORDERS / 2; i++) {
                    int amount = i * 37 % 1_000;
                    String city = CITIES[i % CITIES.length];
                    orders.publish(i + "," + city + "," + amount);
                    if (amount >= 900) {
                        large++;
                        expected.merge(city, 1, Integer::sum);
                    }
                }
                int sofar = large;
                await("the large orders in committed files", () -> lines(files, "large") >= sofar);
                out.printf(
                        "  %d orders published: %d large ones in the committed files %s",
                        (wave + 1) * ORDERS / 2, lines(files, "large"), visible(files, "large"));
            }
            int total = large;
            Expect.that(lines(files, "large") == large, "every large order in a committed file, once");
            Expect.that(visible(files, "large").size() >= 2, "a new file for each commit");
            out.step(
                    "stream 'large-cities', on the other member: new files of legio:/stream-io/large -> city -> topic 'large-cities'");
            var cities = a.<String>memberTopic("large-cities", CAPACITY).subscribe("counter");
            StreamJob toTopic = Streams.on(b)
                    .from(FileStreamSource.of(directory), WatermarkStrategy.none())
                    .map(line -> line.split(",")[1])
                    .to(TopicStreamSink.<String>of("large-cities", CAPACITY))
                    .start("large-cities");
            Map<String, Integer> counted = new TreeMap<>();
            int[] seen = {0};
            await("every city published", () -> {
                for (String city = cities.poll(); city != null; city = cities.poll()) {
                    counted.merge(city, 1, Integer::sum);
                    seen[0]++;
                }
                return seen[0] >= total;
            });
            out.printf("  large orders by city: %s", counted);
            Expect.that(counted.equals(expected), "each large order counted once, in its city");

            toFiles.cancel();
            toTopic.cancel();
            out.printf("  jobs: %s %s, %s %s", toFiles.name(), toFiles.status(), toTopic.name(), toTopic.status());
        }
    }

    /** The committed files of {@code directory}: the visible ones. */
    private static List<String> visible(LegioFiles files, String directory) throws IOException {
        return files.list(directory).stream()
                .filter(name -> !name.startsWith(".") && !name.startsWith("_"))
                .toList();
    }

    /** The lines of the committed files of {@code directory}. */
    private static int lines(LegioFiles files, String directory) {
        try {
            int count = 0;
            for (String name : visible(files, directory)) {
                try (var in = new BufferedReader(
                        new InputStreamReader(files.newInputStream(directory + "/" + name), StandardCharsets.UTF_8))) {
                    count += (int) in.lines().count();
                }
            }
            return count;
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Timed out waiting for " + what);
            }
            Thread.sleep(50);
        }
    }
}
