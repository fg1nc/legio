package io.fginc.legio.examples.compute;

import io.fginc.legio.LegioNode;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.SimulationSeed;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.SplittableRandom;

/// Estimates pi from points in a unit square. Each index owns its random stream.
public final class BatchMonteCarlo {
    private BatchMonteCarlo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("batch-monte-carlo");
    }

    record Trial(SimulationSeed seed) implements Batch.Function<Boolean> {
        @Override
        public Boolean apply(long index) {
            var random = new SplittableRandom(seed.forIndex(index));
            double x = random.nextDouble();
            double y = random.nextDouble();
            return x * x + y * y <= 1;
        }
    }

    /// Runs on two members, keeping only the current page and a running sum.
    public static void run(DemoOutput out) throws Exception {
        var trial = new Trial(new SimulationSeed(2026));
        int count = 1_000_000;
        long reference = 0;
        out.step("Calcul de la référence séquentielle sur un million de points");
        for (long i = 0; i < count; i++) if (trial.apply(i)) reference++;
        out.step("Lecture ordonnée par pages de 1 000 résultats");
        long hits = countHits(trial, count, 2);
        Expect.that(hits == reference, "même nombre de points dans le disque");
        out.printf("π ≈ %.6f sur %d points, %d dans le disque comme en séquentiel", 4.0 * hits / count, count, hits);
    }

    static long countHits(Trial trial, int count, int members) throws Exception {
        try (var cluster = DemoCluster.withSlots(members)) {
            var nodes = new LegioNode[members];
            for (int i = 0; i < members; i++) nodes[i] = cluster.start(i);
            cluster.awaitMembers(members, nodes);
            var batch = new Batch<>(0, count, trial);
            var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
            long hits = 0;
            long seen = 0;
            try (var cursor = batch.cursor(nodes[0], credits, 1000)) {
                for (var page = cursor.nextPage(); !page.isEmpty(); page = cursor.nextPage()) {
                    for (var result : page) {
                        Expect.that(result.index() == seen++, "indices consécutifs");
                        if (result instanceof Batch.Value<Boolean> value && value.value()) hits++;
                    }
                }
                Expect.that(cursor.errors() == 0 && cursor.delivered() == count, "tous les indices ont réussi");
            }
            return hits;
        }
    }
}
