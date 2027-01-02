package io.fginc.legio.examples.compute;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.Topology;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.SimulationSeed;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * Une clôture dépend d'un JAR et d'une map de positions. Les deux sont figés sur disque avant le reçu.
 * La map change ensuite, sans effet sur le calcul. Les trois membres s'arrêtent, repartent sur leurs
 * répertoires, et la même demande retrouve le reçu d'origine.
 */
public final class DurableClosing {
    private static final int POSITIONS = 200;
    private static final int SCENARIOS = 1_000;
    private static final Batch.Credits CREDITS = new Batch.Credits(4, 4_000_000, 500_000);

    private DurableClosing() {}

    public static void main(String[] args) throws Exception {
        Demos.main("durable-batch");
    }

    /** Une ligne du portefeuille, en centimes. */
    public record Position(String book, long cents) implements Serializable {}

    /** Choc aléatoire reproductible : la graine dépend de l'indice du scénario. */
    public static final class Scenario implements DurableBatch.Function<Long> {
        private final long seed;
        /** Chaque membre lit la copie une fois et la garde pour ses scénarios suivants. */
        private transient volatile long[] amounts;

        public Scenario(long seed) {
            this.seed = seed;
        }

        @Override
        public Long apply(long index, DurableBatch.Sources sources) {
            if (amounts == null) {
                var read = LongStream.builder();
                sources.<Integer, Position>map("positions").forEach((id, position) -> read.add(position.cents()));
                amounts = read.build().toArray();
            }
            return value(index, amounts);
        }

        long value(long index, long[] cents) {
            long shock = new SplittableRandom(new SimulationSeed(seed).forIndex(index)).nextLong(-500, 501);
            return LongStream.of(cents).map(amount -> amount * shock / 10_000).sum();
        }
    }

    public static void run(DemoOutput out) throws Exception {
        Path dir = Files.createTempDirectory("legio-durable-closing");
        try (var cluster = DemoCluster.withSlots(3)) {
            var nodes = start(cluster, dir);
            var node = nodes.getFirst();
            var positions = node.<Integer, Position>memberMap("positions");
            long[] cents = LongStream.rangeClosed(1, POSITIONS)
                    .map(rank -> 10_000 * rank)
                    .toArray();
            positions.putAll(IntStream.range(0, POSITIONS)
                    .boxed()
                    .collect(Collectors.toMap(i -> i, i -> new Position("livre-" + i % 7, cents[i]))));

            out.step("Figer le JAR de l'application et les positions du jour");
            var batches = DurableBatches.on(node, "closing-objects");
            var code = batches.freezeCode(jar(dir.resolve("app.jar"), Scenario.class, Position.class));
            var snapshot = batches.freeze("positions/2026-12-24", "positions");
            out.println("code " + code.digest().substring(0, 12) + ", " + snapshot.entries() + " positions copiées");

            out.step("Refuser un JAR auquel il manque une classe");
            var incomplete = batches.freezeCode(jar(dir.resolve("incomplet.jar"), Scenario.class));
            String refusal = null;
            try {
                batches.submit("incomplete", closing(incomplete).reading(snapshot));
            } catch (RuntimeException refused) {
                refusal = refused.getMessage();
            }
            out.println("refus : " + refusal);
            Expect.that(refusal != null && refusal.contains("Position"), "la classe absente est nommée");

            out.step("Modifier les positions, puis soumettre la clôture sur la copie");
            var scenario = new Scenario(42);
            long[] sequential = LongStream.range(0, SCENARIOS)
                    .map(index -> scenario.value(index, cents))
                    .toArray();
            positions.put(0, new Position("livre-0", 999_999_999));
            var closing = closing(code).reading(snapshot);
            long started = System.nanoTime();
            var receipt = batches.submit("closing-2026-12-24", closing);
            check(node, sequential);
            out.println(
                    "terminé en " + (System.nanoTime() - started) / 1_000_000_000 + " s, résultats sur deux disques");
            out.println(SCENARIOS + " scénarios identiques au calcul séquentiel sur les positions d'origine");

            out.step("Arrêter les trois membres, puis les relancer sur leurs répertoires");
            nodes.forEach(LegioNode::shutdown);
            node = start(cluster, dir).getFirst();
            batches = DurableBatches.on(node, "closing-objects");
            Expect.that(snapshot.equals(batches.snapshot("positions/2026-12-24")), "les positions figées sont là");
            var again = batches.submit("closing-2026-12-24", closing);
            Expect.that(!again.created(), "la clôture était déjà acceptée");
            Expect.that(again.acceptedAt().equals(receipt.acceptedAt()), "le reçu porte la date d'origine");
            check(node, sequential);
            out.println("même reçu du " + again.acceptedAt() + ", mêmes résultats, aucun scénario recalculé");
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder())
                        .forEach(path -> path.toFile().delete());
            }
        }
    }

    private static DurableBatch<Long> closing(FrozenCode code) {
        return new DurableBatch<>(0, SCENARIOS, new Scenario(42), code, CREDITS, "closing-results");
    }

    static void awaitSuccess(LegioNode node, String id) {
        Await.until("fin de " + id, () -> node.jobs().status(id).state().terminal());
        var status = node.jobs().status(id);
        Expect.that(status.state() == State.SUCCEEDED, "clôture réussie " + status);
    }

    private static void check(LegioNode node, long[] expected) {
        awaitSuccess(node, "closing-2026-12-24");
        var results = node.<Long, Batch.Result<Long>>memberMap("closing-results");
        for (long s = 0; s < expected.length; s++) {
            Expect.that(new Batch.Value<>(s, expected[(int) s]).equals(results.get(s)), "scénario " + s);
        }
    }

    /** Trois votants, chacun avec son répertoire. La démo tient sur un poste et leur donne trois noms de machine. */
    static List<LegioNode> start(DemoCluster cluster, Path dir) {
        var nodes = new ArrayList<LegioNode>();
        for (int i = 0; i < 3; i++) {
            String id = "ABC".substring(i, i + 1);
            nodes.add(cluster.start(
                    i,
                    config -> config.nodeId(id)
                            .partitionCount(13)
                            .cpVoters("A", "B", "C")
                            .service(Batch.COORDINATION)
                            .persistIdentity(true)
                            .dataDir(dir.resolve(id))
                            .topology(Topology.of("", "machine-" + id))
                            .persistentMaps("closing-objects*", "closing-results*")
                            .persistenceSync(PersistenceSync.ALWAYS)));
        }
        cluster.awaitMembers(3, nodes.toArray(LegioNode[]::new));
        DemoCluster.awaitRedundancy(nodes.getFirst(), Redundancy.SAFE);
        return nodes;
    }

    /** Une application fournit ses propres JAR. La démo emballe ici ses deux classes. */
    static Path jar(Path jar, Class<?>... classes) throws IOException {
        try (var out = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (var type : classes) {
                String path = type.getName().replace('.', '/') + ".class";
                out.putNextEntry(new ZipEntry(path));
                try (var in = type.getClassLoader().getResourceAsStream(path)) {
                    in.transferTo(out);
                }
            }
        }
        return jar;
    }
}
