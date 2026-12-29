package io.fginc.legio.benchmark;

import com.sun.management.OperatingSystemMXBean;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.OptionsBuilder;

/**
 * Runs the benchmarks of this package on Legio and on one other product, in rounds that alternate
 * which one goes first, and compares them with each other and with the previous runs.
 *
 * <p>Takes the arguments of JMH, to select benchmarks or parameters. System properties:
 *
 * <ul>
 *   <li>{@code benchmark.results}: the folder that receives one folder per run ({@link Report}),
 *       {@code results} by default;
 *   <li>{@code benchmark.include}: the benchmarks to run when the arguments name none, a regular
 *       expression; all by default;
 *   <li>{@code benchmark.rival}: the other {@link Product}, {@code HAZELCAST} by default;
 *   <li>{@code benchmark.rounds}: 5 by default;
 *   <li>{@code benchmark.quiet}: processors other programs may use before a round waits for them, 1.5
 *       by default;
 *   <li>{@code benchmark.wait}: how long a round waits for them, in minutes, 10 by default. It then
 *       runs anyway: the report tells how busy the machine was;
 *   <li>{@code benchmark.revision}: the version measured, for the report.
 * </ul>
 */
public final class Comparison {
    /** Set in the forked JVMs, which are told to see fewer processors than the machine has. */
    static final int MACHINE_PROCESSORS =
            Integer.getInteger("benchmark.processors", Runtime.getRuntime().availableProcessors());

    private Comparison() {}

    public static void main(String[] args) throws Exception {
        Path results =
                Path.of(System.getProperty("benchmark.results", "results")).toAbsolutePath();
        int rounds = Integer.getInteger("benchmark.rounds", 5);
        String revision = System.getProperty("benchmark.revision", "unknown");
        var rival = Product.valueOf(System.getProperty("benchmark.rival", Product.HAZELCAST.name()));
        var command = new CommandLineOptions(args);
        String now = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd-HHmmss"));
        Path output = Files.createDirectories(results.resolve(now));
        var report = new Report(output, revision, rounds, rival);
        for (int round = 1; round <= rounds; round++) {
            List<Product> order = List.of(Product.LEGIO, rival);
            for (Product product : round % 2 == 1 ? order : order.reversed()) {
                awaitQuiet();
                List<String> jvm = Jvm.options(product, Jvm.LOAD_PROCESSORS);
                jvm.add("-Dbenchmark.processors=" + MACHINE_PROCESSORS);
                jvm.add("-Dbenchmark.logs=" + output.resolve("logs"));
                var options = new OptionsBuilder()
                        .parent(command)
                        .param("product", product.name())
                        .jvmArgs(jvm.toArray(String[]::new))
                        .addProfiler(Processors.class)
                        .shouldFailOnError(true)
                        .resultFormat(ResultFormatType.JSON)
                        .result(output.resolve("round-" + round + "-" + product + ".json")
                                .toString());
                if (command.getIncludes().isEmpty()) options.include(System.getProperty("benchmark.include", ".*"));
                report.add(product, new Runner(options.build()).run());
                report.write();
            }
        }
        System.out.println(Files.readString(output.resolve(Report.SUMMARY)));
        System.out.println("Results: " + output);
    }

    /** Waits for five seconds during which the other programs are quiet. */
    private static void awaitQuiet() throws InterruptedException, IOException {
        double quiet = Double.parseDouble(System.getProperty("benchmark.quiet", "1.5"));
        long minutes = Long.getLong("benchmark.wait", 10);
        if (minutes == 0) return;
        var os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long tries = minutes * 12;
        for (long i = 0; i < tries; i++) {
            os.getCpuLoad(); // the next call covers the time since this one
            Thread.sleep(5_000);
            double busy = os.getCpuLoad() * MACHINE_PROCESSORS;
            if (busy < quiet) return;
            if (i % 12 == 0) System.out.printf(Locale.ROOT, "Waiting: other programs use %.1f processors%n", busy);
        }
        System.out.println("The machine never got quiet: measuring anyway");
    }
}
