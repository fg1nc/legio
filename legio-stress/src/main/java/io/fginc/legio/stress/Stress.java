package io.fginc.legio.stress;

import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Command line of the release load bench: {@code plan} sizes the virtual machines for the memory the
 * host has free, {@code run} plays a run on machines already up and writes its report, {@code
 * compare} compares two summaries. Exit codes: 0 passed, 1 a lost write, a failed fault or an error,
 * 2 only a performance regression, 64 wrong arguments.
 */
public final class Stress {
    static final int PASSED = 0, FAILED = 1, REGRESSION = 2, USAGE = 64;

    private static final String HELP = """
            legio-stress plan    [--vms 3] [--cpus 4] [--memory-mb 6144] [--servers 4]
                                 [--reserve-mb 4096] [--shrink false] [--env FILE]
            legio-stress run     --version X.Y.Z-rcN [--provider vagrant|docker|local] [--out DIR] ...
            legio-stress compare --previous FILE --current FILE
            Options and defaults: legio-stress/README.md
            """;

    private Stress() {}

    public static void main(String[] args) {
        int code;
        try {
            code = execute(List.of(args));
        } catch (IllegalArgumentException e) {
            System.err.println("legio-stress: " + e.getMessage());
            code = USAGE;
        } catch (IllegalStateException e) {
            System.err.println("legio-stress: " + e.getMessage());
            code = FAILED;
        } catch (Exception e) {
            e.printStackTrace();
            code = FAILED;
        }
        System.exit(code);
    }

    static int execute(List<String> args) throws Exception {
        if (args.isEmpty() || args.getFirst().equals("--help")) {
            System.out.print(HELP);
            return args.isEmpty() ? USAGE : PASSED;
        }
        var options = new Options(args.subList(1, args.size()));
        return switch (args.getFirst()) {
            case "plan" -> plan(options);
            case "run" -> run(options, args);
            case "compare" -> compare(options);
            default -> throw new IllegalArgumentException("Unknown command " + args.getFirst() + "\n" + HELP);
        };
    }

    private static int plan(Options options) throws Exception {
        var wanted = new MemoryPlan(
                options.integer("vms", 3),
                options.integer("cpus", 4),
                options.integer("memory-mb", 6144),
                options.integer("servers", 4),
                false);
        long reserve = options.number("reserve-mb", 4096);
        boolean shrink = options.flag("shrink", false);
        String file = options.text("env", null);
        options.done();
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long free = os.getFreeMemorySize() / (1024 * 1024);
        var plan = wanted.fit(free, reserve, shrink);
        System.out.print("Host memory free: " + free + " MiB\n" + plan.environment());
        if (file != null)
            Files.writeString(
                    Path.of(file),
                    plan.environment(),
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        return PASSED;
    }

    static List<Fault.Kind> faults(List<String> ids) {
        if (ids.equals(List.of("none"))) return List.of();
        var kinds = new ArrayList<Fault.Kind>();
        for (String id : ids) kinds.add(Fault.Kind.of(id));
        return kinds;
    }

    static Bench.Settings settings(Options options, long seed) {
        return new Bench.Settings(
                options.integer("servers", 4),
                options.integer("backups", 2),
                options.duration("duration", "30m"),
                options.list("steps", "8,16,32,64,128").stream()
                        .map(Integer::valueOf)
                        .toList(),
                options.duration("step-length", "60s"),
                faults(options.list("faults", Fault.Kind.ids())),
                options.flag("shuffle", true),
                options.duration("fault-length", "60s"),
                options.integer("clock-skew", 90),
                seed,
                options.text("consistency", "QUORUM"),
                options.number("witness-pause-ms", 50),
                options.integer("witness-writers", 0),
                options.integer("keys", 10_000),
                options.integer("value-bytes", 1024),
                options.integer("file-bytes", 65_536),
                Workload.mix(options.list("mix", "")),
                options.duration("sample-every", "30s"),
                options.duration("recovery-timeout", "5m"));
    }

    private static Comparison.Limits limits(Options options) {
        return new Comparison.Limits(
                options.decimal("max-drop", 15), options.decimal("max-rise", 30), options.number("floor-us", 2000));
    }

    private static int run(Options options, List<String> args) throws Exception {
        String version = options.required("version");
        String provider = options.text("provider", "vagrant");
        int vms = options.integer("vms", 3);
        // Drawn when absent, and written in the report to replay the same schedule.
        long seed = options.number("seed", System.currentTimeMillis() % 1_000_000_000L);
        var settings = settings(options, seed);
        settings.validate();
        var limits = limits(options);
        Path out = Path.of(options.text("out", "build/stress"));
        Path work = Path.of(options.text("work", out.resolve("work").toString()));
        String baseline = options.text("baseline", null);
        String distribution = options.text("distribution", null);
        String image = options.text("image", "legio-stress-server");
        int containerMemory = options.integer("container-memory-mb", 768);
        options.done();
        if (vms < 3) throw new IllegalArgumentException("At least three machines");
        Properties previous =
                baseline != null && Files.isRegularFile(Path.of(baseline)) ? Results.read(Path.of(baseline)) : null;

        Machines machines = switch (provider) {
            case "vagrant" -> new VagrantMachines(vms, settings.servers(), settings.backups(), work);
            case "docker" ->
                new DockerMachines(
                        image,
                        work,
                        vms,
                        settings.servers(),
                        settings.backups(),
                        containerMemory,
                        settings.faults().contains(Fault.Kind.CLOCK_SKEW));
            case "local" -> {
                if (distribution == null)
                    throw new IllegalArgumentException("--provider local needs --distribution DIR");
                yield new LocalMachines(Path.of(distribution), work, vms, settings.servers(), settings.backups());
            }
            default -> throw new IllegalArgumentException("Unknown provider " + provider);
        };
        Results results;
        try (machines) {
            results = new Bench(machines, settings, meta(version, provider, vms, seed, settings, args)).run();
        }
        Comparison comparison = previous == null ? null : Comparison.of(previous, results.summary(), limits);
        String note = previous == null ? "Pas de rapport précédent : cet essai sert de référence au suivant." : null;
        Report.write(out, results, comparison, note);
        System.out.println("Report: " + out.resolve("report.md").toAbsolutePath());
        for (String failure : Report.failures(results, comparison)) System.out.println("FAILED: " + failure);
        return exitCode(results, comparison);
    }

    static int exitCode(Results results, Comparison comparison) {
        if (!results.verified() || !results.faultsPassed()) return FAILED;
        return comparison == null || comparison.passed() ? PASSED : REGRESSION;
    }

    private static Map<String, String> meta(
            String version, String provider, int vms, long seed, Bench.Settings settings, List<String> args) {
        var meta = new LinkedHashMap<String, String>();
        meta.put("version", version);
        meta.put("date", Instant.now().truncatedTo(ChronoUnit.SECONDS).toString());
        meta.put("machines", vms + " (" + provider + ")");
        meta.put("servers", settings.servers() + " par machine");
        String cpus = System.getenv("LEGIO_STRESS_CPUS"), memory = System.getenv("LEGIO_STRESS_MEMORY_MB");
        if (cpus != null && memory != null) meta.put("size", cpus + " vCPU, " + memory + " Mio par machine");
        if ("true".equals(System.getenv("LEGIO_STRESS_SHRUNK"))) meta.put("shrunk", "taille réduite faute de mémoire");
        meta.put("backups", Integer.toString(settings.backups()));
        meta.put("duration", settings.duration().toSeconds() + " s");
        meta.put("consistency", settings.consistency());
        meta.put("seed", Long.toString(seed));
        var command = new ArrayList<>(args);
        if (!command.contains("--seed")) command.addAll(Arrays.asList("--seed", Long.toString(seed)));
        meta.put("command", "legio-stress " + String.join(" ", command));
        return meta;
    }

    private static int compare(Options options) throws Exception {
        var previous = Results.read(Path.of(options.required("previous")));
        var current = Results.read(Path.of(options.required("current")));
        var limits = limits(options);
        options.done();
        var comparison = Comparison.of(previous, current, limits);
        for (var check : comparison.checks())
            System.out.println((check.ok() ? "ok         " : "REGRESSION ") + check.metric() + " "
                    + Results.number(check.previous()) + " -> " + Results.number(check.current()) + " ("
                    + Report.signed(check.changePercent()) + ")");
        return comparison.passed() ? PASSED : REGRESSION;
    }
}
