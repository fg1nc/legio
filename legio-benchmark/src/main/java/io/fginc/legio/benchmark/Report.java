package io.fginc.legio.benchmark;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.RunResult;

/**
 * The results of one run, in its folder: {@value #SUMMARY} to read, {@value #SCORES} for the next runs
 * to compare with. The folders of a machine are its history: their names sort by date.
 */
final class Report {
    static final String SUMMARY = "summary.md";
    private static final String SCORES = "scores.csv";

    /** The percentiles kept; the JSON files of JMH have the others. */
    private static final Set<String> PERCENTILES = Set.of("p0.50", "p0.99", "p0.999");

    private static final String OTHERS = "cpus.others";

    /** One line of the report. */
    private record Measure(String benchmark, String mode, String name, String unit) implements Comparable<Measure> {
        @Override
        public int compareTo(Measure other) {
            return key().compareTo(other.key());
        }

        String key() {
            return benchmark + ";" + mode + ";" + name + ";" + unit;
        }

        /** 1 when the highest value is the best one, -1 when the lowest is, 0 when neither. */
        int direction() {
            if (name.startsWith("cpus.") || name.equals("entriesKept")) return 0;
            return unit.startsWith("ops/") || name.contains("PerSecond") || name.equals("hitPercent") ? 1 : -1;
        }
    }

    /** The median, lowest and highest round. */
    private record Score(double median, double lowest, double highest) {
        static Score of(List<Double> rounds) {
            List<Double> sorted = rounds.stream().sorted().toList();
            return new Score(sorted.get(sorted.size() / 2), sorted.getFirst(), sorted.getLast());
        }
    }

    private final Path folder;
    private final String revision;
    private final int rounds;
    private final Product rival;
    private final Map<Measure, Map<Product, List<Double>>> values = new TreeMap<>();
    /** Legio's median in the latest run that has the measure. */
    private final Map<String, Double> previous = new HashMap<>();

    Report(Path folder, String revision, int rounds, Product rival) throws IOException {
        this.folder = folder;
        this.revision = revision;
        this.rounds = rounds;
        this.rival = rival;
        List<Path> runs;
        try (var siblings = Files.list(folder.getParent())) {
            runs = siblings.filter(run -> Files.exists(run.resolve(SCORES)))
                    .sorted()
                    .toList();
        }
        for (Path run : runs) {
            for (String line : Files.readAllLines(run.resolve(SCORES))) {
                String[] fields = line.split(";");
                if (fields[4].equals(Product.LEGIO.name())) {
                    previous.put(String.join(";", List.of(fields).subList(0, 4)), Double.valueOf(fields[5]));
                }
            }
        }
    }

    void add(Product product, Collection<RunResult> results) {
        for (RunResult result : results) {
            var params = result.getParams();
            StringBuilder benchmark = new StringBuilder(params.getBenchmark()
                    .substring(Report.class.getPackageName().length() + 1));
            for (String key : params.getParamsKeys()) {
                if (!key.equals("product")) {
                    benchmark.append(' ').append(key).append('=').append(params.getParam(key));
                }
            }
            String mode = params.getMode().shortLabel();
            Result<?> primary = result.getPrimaryResult();
            // The percentiles tell what the mean hides, and the counters what a single shot was for.
            if (params.getMode() == Mode.Throughput) add(product, benchmark, mode, "throughput", primary);
            if (params.getMode() == Mode.AverageTime) add(product, benchmark, mode, "mean", primary);
            for (Result<?> one : result.getSecondaryResults().values()) {
                String name = one.getLabel();
                boolean percentile = name.startsWith("p0.") || name.equals("p1.00");
                if (percentile && !PERCENTILES.contains(name)) continue;
                double score = params.getMode() == Mode.SingleShotTime ? mean(result, name, one) : one.getScore();
                add(product, benchmark, mode, name, one.getScoreUnit(), score);
            }
        }
    }

    /** JMH adds up the counters of the iterations: a time or a rate only means something per iteration. */
    private static double mean(RunResult run, String name, Result<?> total) {
        return run.getBenchmarkResults().stream()
                .flatMap(fork -> fork.getIterationResults().stream())
                .map(iteration -> iteration.getSecondaryResults().get(name))
                .filter(Objects::nonNull)
                .mapToDouble(counter -> counter.getScore())
                .average()
                .orElse(total.getScore());
    }

    private void add(Product product, CharSequence benchmark, String mode, String name, Result<?> result) {
        add(product, benchmark, mode, name, result.getScoreUnit(), result.getScore());
    }

    private void add(Product product, CharSequence benchmark, String mode, String name, String unit, double score) {
        values.computeIfAbsent(new Measure(benchmark.toString(), mode, name, unit), k -> new EnumMap<>(Product.class))
                .computeIfAbsent(product, k -> new ArrayList<>())
                .add(score);
    }

    /** Rewrites both files with the rounds done so far. */
    void write() throws IOException {
        StringBuilder scores = new StringBuilder();
        StringBuilder table =
                new StringBuilder("| Benchmark | Measure | Legio | " + rival.label() + " | Better | Legio before |\n");
        table.append("|---|---|---:|---:|---|---:|\n");
        values.forEach((measure, products) -> {
            Map<Product, Score> found = new EnumMap<>(Product.class);
            products.forEach((product, rounds) -> {
                Score score = Score.of(rounds);
                found.put(product, score);
                scores.append(String.join(
                                ";",
                                measure.key(),
                                product.name(),
                                Double.toString(score.median),
                                Double.toString(score.lowest),
                                Double.toString(score.highest)))
                        .append('\n');
            });
            if (measure.name.startsWith("cpus.")) return;
            Score legio = found.get(Product.LEGIO);
            Score other = found.get(rival);
            table.append("| ").append(measure.benchmark).append(" | ").append(measure.name);
            if (!measure.unit.equals("#")) table.append(", ").append(measure.unit);
            table.append(" | ").append(cell(legio));
            table.append(" | ").append(cell(other));
            table.append(" | ").append(better(measure, legio, other));
            table.append(" | ")
                    .append(change(previous.get(measure.key()), legio))
                    .append(" |\n");
        });
        Files.writeString(folder.resolve(SCORES), scores);
        Files.writeString(folder.resolve(SUMMARY), header() + table);
    }

    private String header() {
        List<Double> others = values.entrySet().stream()
                .filter(e -> e.getKey().name.equals(OTHERS))
                .flatMap(e -> e.getValue().values().stream())
                .flatMap(List::stream)
                .toList();
        String busy = others.isEmpty()
                ? "not measured"
                : number(Score.of(others).median) + " in general, " + number(Score.of(others).highest) + " at most";
        return """
                # Legio and %s

                - Run: %s, Legio %s
                - Machine: %s %s, %d processors, Java %s
                - Rounds asked: %d. Each cell: median (lowest – highest round)
                - Processors used by other programs: %s

                "Better" names a product only when all its rounds beat all the rounds of the other one.

                """.formatted(
                        rival.label(),
                        folder.getFileName(),
                        revision,
                        System.getProperty("os.name"),
                        System.getProperty("os.arch"),
                        Comparison.MACHINE_PROCESSORS,
                        System.getProperty("java.runtime.version"),
                        rounds,
                        busy);
    }

    private static String cell(Score score) {
        if (score == null) return "–";
        return number(score.median) + " (" + number(score.lowest) + " – " + number(score.highest) + ")";
    }

    private String better(Measure measure, Score legio, Score other) {
        int direction = measure.direction();
        if (direction == 0 || legio == null || other == null) return "";
        double high = Math.max(legio.median, other.median);
        double low = Math.min(legio.median, other.median);
        String factor = low > 0 ? " × " + number(high / low) : "";
        if (legio.lowest > other.highest) return (direction > 0 ? Product.LEGIO : rival).label() + factor;
        if (other.lowest > legio.highest) return (direction > 0 ? rival : Product.LEGIO).label() + factor;
        return "same";
    }

    private static String change(Double before, Score now) {
        if (before == null || now == null) return "";
        if (before == 0) return number(before);
        return number(before) + String.format(Locale.ROOT, " (%+.0f %%)", 100 * (now.median / before - 1));
    }

    private static String number(double value) {
        double size = Math.abs(value);
        return String.format(Locale.ROOT, size >= 100 ? "%.0f" : size >= 10 ? "%.1f" : "%.2f", value);
    }
}
