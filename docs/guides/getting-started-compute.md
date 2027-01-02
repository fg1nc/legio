[Legio guides](../README.md) / Compute · [Français](getting-started-compute.fr.md)

<!-- Keep in sync with getting-started-compute.fr.md. -->

# Getting started with Compute · Estimate π with Monte Carlo

Estimate π with a million points across two members. Each point gives a true or false result. The member that starts the computation counts the true results one page at a time.

## 1. Run the demo

With a JDK 25, open a terminal at the root of the [Legio repository](https://github.com/fg1nc/legio). On Windows, use `gradlew.bat` in place of `./gradlew`. The demo starts two local members in one JVM and closes them when it finishes. You can run it without Docker.

```bash
./gradlew demo -Pdemo=batch-monte-carlo
```

With seed `2026` the demo counts **784,953 points** in the quarter circle and prints **π ≈ 3.139812**. It compares that count with a sequential run over the same points.

## 2. Understand the calculation

Draw `x` and `y` independently and uniformly from 0 inclusive to 1 exclusive. A point falls inside the quarter circle of radius 1 if `x² + y² ≤ 1`. The square has area 1 and the quarter circle has area π/4. Multiply the fraction of points inside by four.

`4 × 784,953 / 1,000,000 = 3.139812`

## 3. Run the batch in Java

Prepare the libraries and a working directory in a macOS or Linux terminal.

```bash
./gradlew :legio-examples:installDist
cp_legio="$PWD/legio-examples/build/install/legio-demo/lib/*"
cd "$(mktemp -d)"
```

Save this as `Pi.java` in that directory. The program uses `DemoCluster`, a helper from the Legio examples that selects two free ports on `127.0.0.1`.

```java
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.SimulationSeed;
import io.fginc.legio.examples.DemoCluster;
import java.util.SplittableRandom;

public class Pi {
    record Trial(SimulationSeed seed) implements Batch.Function<Boolean> {
        public Boolean apply(long index) {
            var random = new SplittableRandom(seed.forIndex(index));
            double x = random.nextDouble();
            double y = random.nextDouble();
            return x * x + y * y <= 1;
        }
    }

    public static void main(String[] args) throws Exception {
        int n = 1_000_000;
        var trial = new Trial(new SimulationSeed(2026));
        try (var cluster = DemoCluster.withSlots(2)) {
            var a = cluster.start(0, c -> c.javaSerializationAllow(Trial.class.getName()));
            var b = cluster.start(1, c -> c.javaSerializationAllow(Trial.class.getName()));
            cluster.awaitMembers(2, a, b);

            var batch = new Batch<>(0, n, trial);
            var credits = new Batch.Credits(4, 3L * 1024 * 1024, 512 * 1024);
            long hits = 0;
            try (var cursor = batch.cursor(a, credits, 1000)) {
                for (var page = cursor.nextPage(); !page.isEmpty(); page = cursor.nextPage()) {
                    for (var result : page) {
                        if (result instanceof Batch.Value<Boolean> v && v.value()) hits++;
                    }
                }
                if (cursor.errors() != 0 || cursor.delivered() != n) {
                    throw new IllegalStateException("Incomplete batch");
                }
            }
            System.out.println(hits + " / " + n);
            System.out.println("π ≈ " + 4.0 * hits / n);
        }
    }
}
```

Compile and run the program in the same terminal.

```bash
javac -cp "$cp_legio" Pi.java
java -Dlogback.configurationFile=legio-examples-logback.xml -cp ".:$cp_legio" Pi
```

Expected output

```text
784953 / 1000000
π ≈ 3.139812
```

## 4. Check the result

- `Batch` distributes indices 0 through 999,999. Each member explicitly allows the `Trial` class so it can receive work.
- `seed.forIndex(index)` gives an index the same draws even if another member retries it.
- `Credits` limits packets and bytes in flight. The cursor reads up to 1,000 results per page. Only the `hits` counter accumulates. The program checks that all results arrived without errors before dividing.

**Try it.** Change `1000` to `250` in `batch.cursor` and compile and run again. The count stays the same. Next, change the seed to draw a new sample. More points usually reduce the error, though the estimate may not improve on every run.

[Demo source](../../legio-examples/src/main/java/io/fginc/legio/examples/compute/BatchMonteCarlo.java) · [Batch API](../../legio-batch/README.md) · [Compute over a map](compute.md)
