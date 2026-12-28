package io.fginc.legio.stress;

import io.fginc.legio.chaos.History;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * Everything one run measured. {@link #summary()} is the part a later release compares against: it is
 * kept as {@code stress.properties} next to the report, and attached to the GitHub release.
 */
final class Results {
    /** Latencies in microseconds of one operation (or {@code all}) during one phase. */
    record OpStats(String op, long count, long errors, long p50, long p99, long max) {
        static OpStats of(String op, Latencies latencies, long errors) {
            return new OpStats(
                    op,
                    latencies.count(),
                    errors,
                    latencies.percentile(0.50),
                    latencies.percentile(0.99),
                    latencies.max());
        }
    }

    /** A ramp step or the plateau; the first {@link OpStats} is {@code all}. */
    record Step(String name, int concurrency, long startSecond, double seconds, List<OpStats> ops) {
        OpStats all() {
            return ops.getFirst();
        }

        double throughput() {
            return seconds <= 0 ? 0 : all().count() / seconds;
        }

        double errorRate() {
            long total = all().count() + all().errors();
            return total == 0 ? 0 : (double) all().errors() / total;
        }
    }

    final Map<String, String> meta = new LinkedHashMap<>();
    final List<Step> ramp = new ArrayList<>();
    Step plateau;
    final List<Fault.Outcome> faults = new ArrayList<>();
    final List<Sample> samples = new ArrayList<>();
    long[] opsPerSecond = new long[0];
    long[] errorsPerSecond = new long[0];
    History.Report verification;
    String verificationNote = "";

    /** The ramp step of the highest throughput: where adding clients stopped paying. */
    Step saturation() {
        Step best = null;
        for (Step step : ramp) if (best == null || step.throughput() > best.throughput()) best = step;
        return best;
    }

    boolean verified() {
        return verification != null && verification.valid();
    }

    boolean faultsPassed() {
        return faults.stream().noneMatch(Fault.Outcome::failed);
    }

    static String number(double value) {
        return String.format(Locale.ROOT, "%.1f", value);
    }

    /** Keys {@code meta.*} and {@code summary.*}: what a comparison reads. */
    Properties summary() {
        var out = new Properties();
        meta.forEach((k, v) -> out.setProperty("meta." + k, v));
        Step peak = saturation();
        if (peak != null) {
            out.setProperty("summary.peakThroughput", number(peak.throughput()));
            out.setProperty("summary.saturationConcurrency", Integer.toString(peak.concurrency()));
            for (OpStats op : peak.ops()) out.setProperty("summary.p99." + op.op(), Long.toString(op.p99()));
        }
        if (plateau != null) {
            out.setProperty("summary.plateauThroughput", number(plateau.throughput()));
            out.setProperty("summary.plateauErrorRate", String.format(Locale.ROOT, "%.5f", plateau.errorRate()));
        }
        if (verification != null) {
            out.setProperty("summary.acknowledged", Integer.toString(verification.acknowledged()));
            out.setProperty("summary.lost", Integer.toString(verification.lost()));
            out.setProperty("summary.unverified", Integer.toString(verification.unverified()));
        }
        for (var outcome : faults) {
            String key = "summary.fault." + outcome.fault().kind().id;
            out.setProperty(key + ".status", outcome.status());
            out.setProperty(key + ".safeSeconds", number(outcome.safeSeconds()));
        }
        return out;
    }

    /** Sorted, without the date comment of {@link Properties#store}: two runs diff line by line. */
    static String text(Properties properties) {
        var lines = new ArrayList<String>();
        for (String key : properties.stringPropertyNames()) {
            lines.add(escape(key) + "=" + escape(properties.getProperty(key)));
        }
        lines.sort(null);
        return String.join("\n", lines) + "\n";
    }

    private static String escape(String text) {
        var out = new StringBuilder();
        for (char c : text.toCharArray()) {
            switch (c) {
                case '\\', '=', ':', '#', '!' -> out.append('\\').append(c);
                case '\n' -> out.append("\\n");
                default -> {
                    if (c < 0x20 || c > 0x7e) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
                }
            }
        }
        return out.toString();
    }

    static Properties read(Path file) throws IOException {
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1)) {
            var out = new Properties();
            out.load(reader);
            return out;
        }
    }

    static Properties parse(String text) throws IOException {
        var out = new Properties();
        out.load(new StringReader(text));
        return out;
    }
}
