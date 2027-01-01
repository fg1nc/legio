package io.fginc.legio.benchmark;

import com.sun.management.OperatingSystemMXBean;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Compares the garbage collectors of the data members: the same data, the same rate of operations, one
 * new cluster per collector, in rounds that change the order.
 *
 * <p>The operations follow a timetable, and their time counts from the moment they were due: an
 * operation held up by a pause, and those queued behind it, are all seen late. System properties, besides
 * {@code benchmark.results}, {@code benchmark.quiet}, {@code benchmark.wait} and {@code benchmark.revision}
 * of {@link Comparison}:
 *
 * <ul>
 *   <li>{@code benchmark.rounds}: 3 by default;
 *   <li>{@code collector.names}: {@code Serial,G1,Z} by default;
 *   <li>{@code collector.jvm}: the JVM options of a member, separated by spaces;
 *   <li>{@code collector.entries}, {@code collector.accounts}: entries under load and accounts the
 *       computations read;
 *   <li>{@code collector.rate}: operations per second, four reads for one write;
 *   <li>{@code collector.computations}: computations at the same time in the second phase;
 *   <li>{@code collector.seconds}: length of a phase, after as much warm-up, 60 at most;
 *   <li>{@code collector.launcher}: a program that receives the index of a member, then its command
 *       line, and runs it. None by default.
 * </ul>
 */
public final class Collectors {
    static final int MEMBERS = 3;

    private static final int CALLERS = 256;
    private static final int VALUE_BYTES = 128;

    /** {@code -Xlog} writes the time in milliseconds since 1970, then the tags. */
    private static final Pattern PAUSE = Pattern.compile("^\\[(\\d+)ms].* Total: +(\\d+) ns");

    /** The JVM writes the decimal comma of the system's language. */
    private static final Pattern STALL = Pattern.compile("^\\[(\\d+)ms].*Allocation Stall .* ([0-9.,]+)ms");

    private final Path output;
    private final int entries = Integer.getInteger("collector.entries", 9_000_000);
    private final int accounts = Integer.getInteger("collector.accounts", 500_000);
    private final int rate = Integer.getInteger("collector.rate", 20_000);
    private final int computations = Integer.getInteger("collector.computations", 2);
    private final int seconds = Integer.getInteger("collector.seconds", 120);
    private final List<String> jvm = List.of(System.getProperty("collector.jvm", "-Xmx4g -XX:ActiveProcessorCount=3")
            .strip()
            .split("\\s+"));
    private final List<String> rows = new ArrayList<>();
    private final List<String> failed = new ArrayList<>();
    /** Phase and collector, then measure, then one value per round. */
    private final Map<String, Map<String, List<Double>>> results = new LinkedHashMap<>();

    private Collectors(Path output) {
        this.output = output;
    }

    public static void main(String[] args) throws Exception {
        String now = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd-HHmmss"));
        Path output =
                Files.createDirectories(Path.of(System.getProperty("benchmark.results", "results"), "collectors-" + now)
                        .toAbsolutePath());
        new Collectors(output).run();
        System.out.println(Files.readString(output.resolve(Report.SUMMARY)));
        System.out.println("Results: " + output);
    }

    private void run() throws Exception {
        List<String> names =
                List.of(System.getProperty("collector.names", "Serial,G1,Z").split(","));
        int rounds = Integer.getInteger("benchmark.rounds", 3);
        for (int round = 1; round <= rounds; round++) {
            var order = new ArrayList<>(names);
            Collections.rotate(order, 1 - round);
            for (String collector : order) {
                Comparison.awaitQuiet();
                System.out.printf("Round %d of %d: %s%n", round, rounds, collector);
                try (var members = new Members(collector, round)) {
                    measure(members, collector, round);
                } catch (IOException | RuntimeException e) {
                    // A member killed for its memory says something about its collector: note it, go on.
                    failed.add("Round " + round + ", " + collector + ": " + e);
                    e.printStackTrace();
                }
                write(rounds);
            }
        }
    }

    private void measure(Members members, String collector, int round) throws Exception {
        LegioMap<String, byte[]> load = members.node.memberMap("load");
        LegioMap<String, String> ledger = members.node.memberMap("ledger");
        byte[] value = Data.value(VALUE_BYTES);
        long from = System.currentTimeMillis();
        Data.forEach(entries, i -> load.set("customer-" + i, value));
        Data.forEach(accounts, i -> ledger.set("account-" + i, CollectorMember.account(i)));
        long until = System.currentTimeMillis();
        var filling = new LinkedHashMap<String, Double>();
        filling.put("seconds to fill", (until - from) / 1e3);
        pauses(members, filling, from, until);
        filling.put("suspected", (double) members.said(" is suspected"));
        filling.put("declared dead", (double) members.said(" is declared dead"));
        record("filling", collector, round, filling);
        phase(members, load, 0, Math.min(seconds, 60));
        record("data", collector, round, phase(members, load, 0, seconds));
        phase(members, load, computations, Math.min(seconds, 60));
        record("data and computations", collector, round, phase(members, load, computations, seconds));
        int size = load.size();
        if (size != entries) System.out.println("WRONG SIZE: " + size + " entries instead of " + entries);
    }

    private Map<String, Double> phase(Members members, LegioMap<String, byte[]> map, int computing, int length)
            throws InterruptedException, IOException {
        var failed = new AtomicInteger();
        var wrong = new AtomicInteger();
        var lost = new AtomicInteger();
        var computed = new AtomicInteger();
        var longest = new AtomicLong();
        var hiccup = new AtomicLong();
        long interval = TimeUnit.SECONDS.toNanos(1) * CALLERS / rate;
        int each = (int) (TimeUnit.SECONDS.toNanos(length) / interval);
        long[][] times = new long[CALLERS][each];
        byte[] value = Data.value(VALUE_BYTES);
        Map<String, Long> expected = CollectorMember.expected(accounts);
        long from = System.currentTimeMillis();
        long cpu = members.sum("cpu");
        var os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long own = os.getProcessCpuTime();
        os.getCpuLoad(); // the next call covers the time since this one
        long start = System.nanoTime();
        long end = start + TimeUnit.SECONDS.toNanos(length);
        var threads = new ArrayList<Thread>();
        for (int c = 0; c < CALLERS; c++) {
            long[] mine = times[c];
            long first = start + interval * c / CALLERS;
            threads.add(Thread.ofVirtual().start(() -> {
                for (int i = 0; i < each; i++) {
                    long due = first + i * interval;
                    for (long wait = due - System.nanoTime(); wait > 0; wait = due - System.nanoTime())
                        LockSupport.parkNanos(wait);
                    var random = ThreadLocalRandom.current();
                    String key = "customer-" + random.nextInt(entries);
                    try {
                        if (random.nextInt(5) == 0) map.set(key, value);
                        else if (map.get(key) == null) lost.incrementAndGet();
                    } catch (RuntimeException e) {
                        if (failed.getAndIncrement() < 3) System.out.println("Failed: " + e);
                    }
                    mine[i] = System.nanoTime() - due;
                }
            }));
        }
        for (int c = 0; c < computing; c++) {
            threads.add(Thread.ofPlatform().start(() -> {
                while (System.nanoTime() < end) {
                    long began = System.nanoTime();
                    try {
                        var totals = members.node
                                .executor()
                                .aggregate("ledger", new CollectorMember.Totals(), new CollectorMember.Add())
                                .join();
                        if (!totals.equals(expected)) wrong.incrementAndGet();
                        computed.incrementAndGet();
                    } catch (RuntimeException e) {
                        if (failed.getAndIncrement() < 3) System.out.println("Failed: " + e);
                    }
                    longest.accumulateAndGet(System.nanoTime() - began, Math::max);
                }
            }));
        }
        // How late this process or the whole machine is by itself: the noise under the other figures.
        threads.add(Thread.ofPlatform().start(() -> {
            while (System.nanoTime() < end) {
                long before = System.nanoTime();
                LockSupport.parkNanos(1_000_000);
                hiccup.accumulateAndGet(System.nanoTime() - before - 1_000_000, Math::max);
            }
        }));
        Data.join(threads);
        double elapsed = (System.nanoTime() - start) / 1e9;
        long until = System.currentTimeMillis();
        double machine = os.getCpuLoad() * Comparison.MACHINE_PROCESSORS;
        double used = (members.sum("cpu") - cpu) / 1e9 / elapsed;

        long[] all = Arrays.stream(times).flatMapToLong(Arrays::stream).sorted().toArray();
        var out = new LinkedHashMap<String, Double>();
        pauses(members, out, from, until);
        out.put("p50, ms", at(all, 0.5));
        out.put("p99, ms", at(all, 0.99));
        out.put("p99.9, ms", at(all, 0.999));
        out.put("longest, ms", at(all, 1));
        out.put("computations per minute", computed.get() * 60 / elapsed);
        out.put("longest computation, ms", longest.get() / 1e6);
        out.put("wrong computations", (double) wrong.get());
        out.put("failures", (double) failed.get());
        out.put("missing entries", (double) lost.get());
        out.put("processors per member", used / MEMBERS);
        out.put("memory per member, MiB", members.sum("rss") / 1024.0 / 1024 / MEMBERS);
        out.put("suspected, since the start", (double) members.said(" is suspected"));
        out.put("declared dead, since the start", (double) members.said(" is declared dead"));
        out.put("noise of the bench, ms", hiccup.get() / 1e6);
        out.put("processors of other programs", machine - used - (os.getProcessCpuTime() - own) / 1e9 / elapsed);
        return out;
    }

    private static void pauses(Members members, Map<String, Double> out, long from, long until) throws IOException {
        List<double[]> pauses = members.log(PAUSE, 1e-6, from, until);
        out.put(
                "longest pause, ms",
                pauses.stream().mapToDouble(p -> p[0]).max().orElse(0));
        out.put("pauses over 10 ms", (double)
                pauses.stream().filter(p -> p[0] > 10).count());
        out.put(
                "time paused, % of a member",
                pauses.stream().mapToDouble(p -> p[0]).sum() * 100 / (until - from) / MEMBERS);
        List<double[]> stalls = members.log(STALL, 1, from, until);
        out.put(
                "longest wait for memory (ZGC), ms",
                stalls.stream().mapToDouble(p -> p[0]).max().orElse(0));
    }

    private static double at(long[] sorted, double quantile) {
        return sorted[(int) Math.min(sorted.length - 1, Math.ceil(quantile * sorted.length) - 1)] / 1e6;
    }

    private void record(String phase, String collector, int round, Map<String, Double> measures) {
        var columns = results.computeIfAbsent(phase + "\t" + collector, k -> new LinkedHashMap<>());
        measures.forEach((name, value) -> {
            columns.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
            rows.add(String.format(Locale.ROOT, "%s;%s;%d;%s;%.3f", phase, collector, round, name, value));
        });
        System.out.println("  " + phase + ": " + measures);
    }

    private void write(int rounds) throws IOException {
        Files.write(output.resolve("collectors.csv"), rows);
        var text = new StringBuilder("# Garbage collectors\n\n");
        text.append("Legio ").append(System.getProperty("benchmark.revision", "unknown"));
        text.append(", Java ").append(Runtime.version()).append(", ").append(System.getProperty("os.name"));
        text.append(", ").append(LocalDateTime.now().withNano(0)).append(".\n\n");
        text.append(String.format(
                Locale.ROOT,
                "%d members (`%s`), %,d entries of %d bytes with one backup, %,d operations per second, %d computations"
                        + " at once on %,d accounts, %d s per phase, %d rounds. Median, then lowest to highest.%n",
                MEMBERS,
                String.join(" ", jvm),
                entries,
                VALUE_BYTES,
                rate,
                computations,
                accounts,
                seconds,
                rounds));
        for (String phase :
                results.keySet().stream().map(k -> k.split("\t")[0]).distinct().toList()) {
            var columns = results.keySet().stream()
                    .filter(k -> k.startsWith(phase + "\t"))
                    .sorted()
                    .toList();
            text.append("\n## ").append(phase).append("\n\n|");
            for (String column : columns) text.append(" | ").append(column, column.indexOf('\t') + 1, column.length());
            text.append(" |\n|---|").append("---:|".repeat(columns.size())).append('\n');
            for (String measure : results.get(columns.getFirst()).keySet()) {
                text.append("| ").append(measure);
                for (String column : columns) {
                    double[] v = results.get(column).get(measure).stream()
                            .mapToDouble(d -> d)
                            .sorted()
                            .toArray();
                    text.append(
                            String.format(Locale.ROOT, " | %.4g (%.4g–%.4g)", v[v.length / 2], v[0], v[v.length - 1]));
                }
                text.append(" |\n");
            }
        }
        if (!failed.isEmpty()) text.append("\n## Runs that failed\n\n");
        for (String run : failed) text.append("- ").append(run).append('\n');
        Files.writeString(output.resolve(Report.SUMMARY), text);
    }

    /** The data members of one cluster, and this JVM as a member without data. */
    private final class Members implements AutoCloseable {
        private final List<Process> processes = new ArrayList<>();
        private final List<BufferedReader> answers = new ArrayList<>();
        private final List<Path> logs = new ArrayList<>();
        private final List<Path> pauses = new ArrayList<>();
        final LegioNode node;

        Members(String collector, int round) throws IOException {
            String name = "collectors-" + ProcessHandle.current().pid();
            int port = Cluster.freePorts();
            for (int i = 0; i < MEMBERS; i++) {
                String file = collector + "-" + round + "-" + i;
                Path pause = output.resolve(file + ".gc");
                Path log = output.resolve(file + ".log");
                var command = new ArrayList<String>();
                String launcher = System.getProperty("collector.launcher");
                if (launcher != null) command.addAll(List.of(launcher, Integer.toString(i)));
                command.add(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString());
                command.addAll(jvm);
                command.addAll(List.of(
                        "-XX:+Use" + collector + "GC",
                        "-XX:+ExitOnOutOfMemoryError",
                        "-Xlog:gc,safepoint:file=" + pause + ":timemillis,tags:filecount=0",
                        "-cp",
                        System.getProperty("java.class.path"),
                        CollectorMember.class.getName(),
                        name,
                        Integer.toString(port),
                        Integer.toString(i)));
                Process process =
                        new ProcessBuilder(command).redirectError(log.toFile()).start();
                Runtime.getRuntime().addShutdownHook(new Thread(process::destroyForcibly));
                processes.add(process);
                answers.add(new BufferedReader(new InputStreamReader(process.getInputStream())));
                logs.add(log);
                pauses.add(pause);
            }
            for (BufferedReader answer : answers) {
                String line = answer.readLine();
                if (!"started".equals(line)) throw new IOException("a member did not start, see " + output);
            }
            node = CollectorMember.start(name, port, MEMBERS, false);
            Cluster.await(
                    120,
                    () -> node.members().size() == MEMBERS + 1
                            && node.isReady()
                            && sum(Integer.toString(MEMBERS + 1)) == MEMBERS);
        }

        long sum(String question) {
            long sum = 0;
            try {
                for (int i = 0; i < MEMBERS; i++) {
                    var in = processes.get(i).getOutputStream();
                    in.write((question + "\n").getBytes());
                    in.flush();
                    String answer = answers.get(i).readLine();
                    if (answer == null) throw new IOException("member " + i + " stopped, see " + logs.get(i));
                    sum += Long.parseLong(answer);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return sum;
        }

        /** The durations {@code pattern} finds in the JVM logs between two instants, in milliseconds. */
        List<double[]> log(Pattern pattern, double unit, long from, long until) throws IOException {
            var out = new ArrayList<double[]>();
            for (Path file : pauses) {
                for (String line : Files.readAllLines(file)) {
                    Matcher found = pattern.matcher(line);
                    if (!found.find()) continue;
                    long at = Long.parseLong(found.group(1));
                    if (at >= from && at <= until)
                        out.add(new double[] {Double.parseDouble(found.group(2).replace(',', '.')) * unit});
                }
            }
            return out;
        }

        long said(String words) throws IOException {
            long count = 0;
            for (Path file : logs) {
                try (Stream<String> lines = Files.lines(file)) {
                    count += lines.filter(l -> l.contains(words)).count();
                }
            }
            return count;
        }

        @Override
        public void close() throws IOException {
            node.close();
            for (Process process : processes) process.getOutputStream().close();
            try {
                for (Process process : processes) if (!process.waitFor(30, TimeUnit.SECONDS)) process.destroyForcibly();
            } catch (InterruptedException e) {
                processes.forEach(Process::destroyForcibly);
                Thread.currentThread().interrupt();
            }
        }
    }
}
