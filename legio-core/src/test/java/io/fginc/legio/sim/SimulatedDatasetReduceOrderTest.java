package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.dataset.api.Dataset;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * {@code reduceByKey} asks for an associative function only, like {@code Dataset.reduce}: with one
 * that is not commutative (concatenation), it folds the values in the order of the dataset whatever
 * member holds each partition.
 */
class SimulatedDatasetReduceOrderTest {

    @Test
    void reduceByKeyFoldsInTheOrderOfTheDataset() {
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            List<String> elements = IntStream.range(0, 12)
                    .mapToObj(i -> String.format("%02d", i))
                    .toList();
            String expected = String.join("", elements);
            Dataset<String> dataset = a.datasets().fromCollection(elements, 12);

            assertEquals(
                    expected,
                    sim.result(dataset.reduceAsync(String::concat), Duration.ofMinutes(2))
                            .orElseThrow(),
                    "Dataset.reduce");
            Map<String, String> byKey = sim.result(
                    dataset.toKeyed(x -> x.compareTo("06") < 0 ? "low" : "high", x -> x)
                            .reduceByKey(String::concat)
                            .collectAsMapAsync(),
                    Duration.ofMinutes(2));
            assertEquals(Map.of("low", "000102030405", "high", "060708091011"), byKey, "reduceByKey");
        });
    }
}
