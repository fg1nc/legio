package io.fginc.legio.stress;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Static SVG charts of a run, without any library: one axis each, thin lines, direct labels, recessive
 * grid. They are read as images in the Markdown report, so the tables of the report carry the values.
 */
final class Charts {
    static final String[] SERIES = {"#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"};
    static final String CRITICAL = "#dc3c3d";
    static final String TEXT = "#191919";
    static final String MUTED = "#666666";
    static final String GRID = "#e6e6e6";
    static final String BAND = "#efefef";

    private static final int WIDTH = 900, HEIGHT = 320, LEFT = 64, RIGHT = 110, TOP = 34, BOTTOM = 44;

    private Charts() {}

    /** One line of a chart: its name and its points (x, y). */
    record Series(String name, String color, double[] x, double[] y) {}

    /** A shaded band of the x axis (a fault) with its label. */
    record Band(double from, double to, String label) {}

    private static String f(double value) {
        return String.format(Locale.ROOT, "%.1f", value);
    }

    static String escape(String text) {
        return text.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;");
    }

    static double niceCeiling(double value) {
        if (value <= 0) return 1;
        double magnitude = Math.pow(10, Math.floor(Math.log10(value)));
        for (double step : new double[] {1, 2, 2.5, 5, 10}) if (step * magnitude >= value) return step * magnitude;
        return 10 * magnitude;
    }

    static String lines(
            String title,
            String xLabel,
            String yLabel,
            List<Series> series,
            List<Band> bands,
            Map<Double, String> xTicks) {
        double maxX = 1, maxY = 0;
        for (Series s : series) {
            for (double x : s.x()) maxX = Math.max(maxX, x);
            for (double y : s.y()) maxY = Math.max(maxY, y);
        }
        for (Band band : bands) maxX = Math.max(maxX, band.to());
        maxY = niceCeiling(maxY * 1.05);
        double plotW = WIDTH - LEFT - RIGHT, plotH = HEIGHT - TOP - BOTTOM;
        double sx = plotW / maxX, sy = plotH / maxY;
        var svg = new StringBuilder();
        svg.append("<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"")
                .append(WIDTH)
                .append("\" height=\"")
                .append(HEIGHT)
                .append("\" viewBox=\"0 0 ")
                .append(WIDTH)
                .append(' ')
                .append(HEIGHT)
                .append("\" font-family=\"system-ui, sans-serif\" font-size=\"12\" role=\"img\" aria-label=\"")
                .append(escape(title))
                .append("\">\n");
        svg.append("<rect width=\"100%\" height=\"100%\" fill=\"#ffffff\"/>\n");
        svg.append("<text x=\"")
                .append(LEFT)
                .append("\" y=\"20\" fill=\"")
                .append(TEXT)
                .append("\" font-size=\"14\" font-weight=\"600\">")
                .append(escape(title))
                .append("</text>\n");
        for (Band band : bands) {
            double x0 = LEFT + band.from() * sx, x1 = LEFT + Math.max(band.to(), band.from() + 1) * sx;
            svg.append("<rect x=\"")
                    .append(f(x0))
                    .append("\" y=\"")
                    .append(TOP)
                    .append("\" width=\"")
                    .append(f(x1 - x0))
                    .append("\" height=\"")
                    .append(f(plotH))
                    .append("\" fill=\"")
                    .append(BAND)
                    .append("\"/>\n");
            svg.append("<text x=\"")
                    .append(f(x0 + 3))
                    .append("\" y=\"")
                    .append(TOP + 12)
                    .append("\" fill=\"")
                    .append(MUTED)
                    .append("\" font-size=\"10\">")
                    .append(escape(band.label()))
                    .append("</text>\n");
        }
        for (int i = 0; i <= 4; i++) {
            double value = maxY * i / 4;
            double y = TOP + plotH - value * sy;
            svg.append("<line x1=\"")
                    .append(LEFT)
                    .append("\" x2=\"")
                    .append(f(LEFT + plotW))
                    .append("\" y1=\"")
                    .append(f(y))
                    .append("\" y2=\"")
                    .append(f(y))
                    .append("\" stroke=\"")
                    .append(GRID)
                    .append("\" stroke-width=\"1\"/>\n");
            svg.append("<text x=\"")
                    .append(LEFT - 6)
                    .append("\" y=\"")
                    .append(f(y + 4))
                    .append("\" text-anchor=\"end\" fill=\"")
                    .append(MUTED)
                    .append("\">")
                    .append(compact(value))
                    .append("</text>\n");
        }
        for (var tick : xTicks.entrySet()) {
            double x = LEFT + tick.getKey() * sx;
            svg.append("<text x=\"")
                    .append(f(x))
                    .append("\" y=\"")
                    .append(f(TOP + plotH + 16))
                    .append("\" text-anchor=\"middle\" fill=\"")
                    .append(MUTED)
                    .append("\">")
                    .append(escape(tick.getValue()))
                    .append("</text>\n");
        }
        svg.append("<text x=\"")
                .append(f(LEFT + plotW / 2))
                .append("\" y=\"")
                .append(HEIGHT - 8)
                .append("\" text-anchor=\"middle\" fill=\"")
                .append(MUTED)
                .append("\">")
                .append(escape(xLabel))
                .append("</text>\n");
        svg.append("<text transform=\"translate(14 ")
                .append(f(TOP + plotH / 2))
                .append(") rotate(-90)\" text-anchor=\"middle\" fill=\"")
                .append(MUTED)
                .append("\">")
                .append(escape(yLabel))
                .append("</text>\n");
        var labels = new ArrayList<double[]>();
        for (Series s : series) {
            if (s.x().length == 0) continue;
            svg.append("<polyline fill=\"none\" stroke=\"")
                    .append(s.color())
                    .append("\" stroke-width=\"2\" stroke-linejoin=\"round\" points=\"");
            for (int i = 0; i < s.x().length; i++) {
                svg.append(f(LEFT + s.x()[i] * sx))
                        .append(',')
                        .append(f(TOP + plotH - s.y()[i] * sy))
                        .append(' ');
            }
            svg.append("\"/>\n");
            if (s.x().length == 1) {
                svg.append("<circle cx=\"")
                        .append(f(LEFT + s.x()[0] * sx))
                        .append("\" cy=\"")
                        .append(f(TOP + plotH - s.y()[0] * sy))
                        .append("\" r=\"4\" fill=\"")
                        .append(s.color())
                        .append("\"/>\n");
            }
            int last = s.x().length - 1;
            double y = TOP + plotH - s.y()[last] * sy + 4;
            // Keep the end labels of close lines apart.
            for (double[] placed : labels) if (Math.abs(placed[0] - y) < 14) y = placed[0] + 14;
            labels.add(new double[] {y});
            svg.append("<text x=\"")
                    .append(f(LEFT + plotW + 6))
                    .append("\" y=\"")
                    .append(f(y))
                    .append("\" fill=\"")
                    .append(TEXT)
                    .append("\">")
                    .append(escape(s.name()))
                    .append("</text>\n");
        }
        svg.append("<line x1=\"")
                .append(LEFT)
                .append("\" x2=\"")
                .append(f(LEFT + plotW))
                .append("\" y1=\"")
                .append(f(TOP + plotH))
                .append("\" y2=\"")
                .append(f(TOP + plotH))
                .append("\" stroke=\"")
                .append(MUTED)
                .append("\" stroke-width=\"1\"/>\n");
        return svg.append("</svg>\n").toString();
    }

    static String compact(double value) {
        if (value >= 1_000_000) return f(value / 1_000_000) + " M";
        if (value >= 10_000) return Math.round(value / 1000) + " k";
        if (value >= 100 || value == Math.rint(value)) return Long.toString(Math.round(value));
        return f(value);
    }

    /** Operations and errors per second, averaged over {@code window} seconds, with the faults. */
    static String throughput(Results results, int window) {
        var bands = new ArrayList<Band>();
        for (var outcome : results.faults) {
            if (outcome.startSecond() < 0) continue;
            bands.add(new Band(
                    outcome.startSecond(),
                    Math.max(outcome.repairedSecond(), outcome.startSecond() + 1),
                    outcome.fault().kind().id));
        }
        var ticks = new TreeMap<Double, String>();
        for (Results.Step step : results.ramp) ticks.put((double) step.startSecond(), "×" + step.concurrency());
        if (results.plateau != null)
            ticks.put((double) results.plateau.startSecond(), "plateau ×" + results.plateau.concurrency());
        return lines(
                "Débit et erreurs pendant l'essai",
                "temps (paliers : clients simultanés)",
                "opérations par seconde",
                List.of(
                        average("réussies/s", SERIES[0], results.opsPerSecond, window),
                        average("erreurs/s", CRITICAL, results.errorsPerSecond, window)),
                bands,
                ticks);
    }

    private static Series average(String name, String color, long[] perSecond, int window) {
        int n = perSecond.length / window;
        double[] x = new double[n], y = new double[n];
        for (int i = 0; i < n; i++) {
            long sum = 0;
            for (int j = 0; j < window; j++) sum += perSecond[i * window + j];
            x[i] = i * window + window / 2.0;
            y[i] = (double) sum / window;
        }
        return new Series(name, color, x, y);
    }

    /** p50 and p99 of all operations at each ramp step, in milliseconds. */
    static String latency(Results results) {
        int n = results.ramp.size();
        double[] x = new double[n], p50 = new double[n], p99 = new double[n];
        var ticks = new TreeMap<Double, String>();
        for (int i = 0; i < n; i++) {
            var step = results.ramp.get(i);
            x[i] = i + 0.5;
            p50[i] = step.all().p50() / 1000.0;
            p99[i] = step.all().p99() / 1000.0;
            ticks.put(x[i], "×" + step.concurrency());
        }
        return lines(
                "Latences par palier (toutes opérations)",
                "clients simultanés",
                "millisecondes",
                List.of(new Series("p99", SERIES[1], x, p99), new Series("p50", SERIES[0], x, p50)),
                List.of(),
                withEnd(ticks, n));
    }

    private static Map<Double, String> withEnd(TreeMap<Double, String> ticks, int n) {
        ticks.put((double) n, "");
        return ticks;
    }

    /** Memory of the servers of each machine, summed, over the run, in GiB. */
    static String memory(Results results) {
        var byMachine = new TreeMap<String, TreeMap<Long, Double>>();
        for (Sample sample : results.samples) {
            String machine = sample.node().contains("/")
                    ? sample.node().substring(0, sample.node().indexOf('/'))
                    : sample.node();
            byMachine
                    .computeIfAbsent(machine, k -> new TreeMap<>())
                    .merge(sample.second(), sample.memoryBytes() / (1024.0 * 1024 * 1024), Double::sum);
        }
        var series = new ArrayList<Series>();
        int i = 0;
        for (var entry : byMachine.entrySet()) {
            var points = entry.getValue();
            double[] x = new double[points.size()], y = new double[points.size()];
            int j = 0;
            for (var point : points.entrySet()) {
                x[j] = point.getKey();
                y[j++] = point.getValue();
            }
            series.add(new Series(entry.getKey(), SERIES[i++ % SERIES.length], x, y));
        }
        var bands = new ArrayList<Band>();
        for (var outcome : results.faults)
            if (outcome.startSecond() >= 0)
                bands.add(new Band(
                        outcome.startSecond(),
                        outcome.repairedSecond(),
                        outcome.fault().kind().id));
        return lines("Mémoire des serveurs par VM", "temps (s)", "Gio", series, bands, Map.of());
    }
}
