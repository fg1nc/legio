package io.fginc.legio.stress;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;

/**
 * The summary of a run against the one of the previous release. Two measures, on the fault-free ramp
 * so that a fault cannot hide or fake a regression: the peak throughput, which may drop by at most
 * {@code maxDropPercent}, and the p99 of each operation at that peak, which may rise by at most
 * {@code maxRisePercent} unless the rise is below {@code floorMicros} (a few hundred microseconds on
 * a fast operation are noise).
 */
record Comparison(String previousVersion, List<Check> checks) {
    /** One measure: its value before and now, the change and the limit, in percent. */
    record Check(
            String metric, double previous, double current, double changePercent, double limitPercent, boolean ok) {}

    record Limits(double maxDropPercent, double maxRisePercent, long floorMicros) {}

    boolean passed() {
        return checks.stream().allMatch(Check::ok);
    }

    static double change(double previous, double current) {
        return previous == 0 ? 0 : (current - previous) / previous * 100;
    }

    static Comparison of(Properties previous, Properties current, Limits limits) {
        var checks = new ArrayList<Check>();
        String peak = "summary.peakThroughput";
        if (previous.containsKey(peak) && current.containsKey(peak)) {
            double before = Double.parseDouble(previous.getProperty(peak));
            double now = Double.parseDouble(current.getProperty(peak));
            double change = change(before, now);
            checks.add(new Check(
                    "débit maximal (op/s)",
                    before,
                    now,
                    change,
                    -limits.maxDropPercent(),
                    change >= -limits.maxDropPercent()));
        }
        var keys = new TreeSet<String>();
        for (String key : current.stringPropertyNames()) if (key.startsWith("summary.p99.")) keys.add(key);
        for (String key : keys) {
            if (!previous.containsKey(key)) continue;
            long before = Long.parseLong(previous.getProperty(key));
            long now = Long.parseLong(current.getProperty(key));
            double change = change(before, now);
            boolean ok = change <= limits.maxRisePercent() || now - before < limits.floorMicros();
            checks.add(new Check(
                    "p99 " + key.substring("summary.p99.".length()) + " (µs)",
                    before,
                    now,
                    change,
                    limits.maxRisePercent(),
                    ok));
        }
        return new Comparison(previous.getProperty("meta.version", "?"), List.copyOf(checks));
    }
}
