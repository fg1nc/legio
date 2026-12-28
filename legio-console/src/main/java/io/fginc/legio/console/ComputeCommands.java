package io.fginc.legio.console;

import io.fginc.legio.Applications;
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.cli.CommandSession;
import io.fginc.legio.console.ComputeTasks.Cities;
import io.fginc.legio.console.ComputeTasks.CityTotal;
import io.fginc.legio.console.ComputeTasks.NodeInfo;
import io.fginc.legio.console.ComputeTasks.Share;
import io.fginc.legio.console.ComputeTasks.Totals;
import io.fginc.legio.console.ComputeTasks.Where;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/**
 * The console's {@link ClusterExecutor} commands: fake orders in map {@value #ORDERS}, map/reduce
 * over them where they are stored, a task on a key's primary, a task on every node. The tasks come
 * from {@link ComputeTasks}, shipped to the cluster as an application before each command: any data
 * member runs them, a {@code legio-server} or another application without the console's classes
 * included. An enabled worker can run tasks without owning data.
 */
final class ComputeCommands {

    /** The map {@code fill} writes and {@code total}/{@code top} read. */
    static final String ORDERS = "orders";

    /** Seed of {@code fill} when none is given: the same orders on every run. */
    static final long DEFAULT_SEED = 2026;

    /** How long a command waits for its tasks. */
    private static final long TIMEOUT_SECONDS = 120;

    /** Concurrent writers of {@code fill}. */
    private static final int WRITERS = 32;

    private final LegioNode legio;
    private final CommandSession session;
    private final ConsoleOutput out;
    private final TaskClasses tasks = TaskClasses.of("legio-console", ComputeTasks.class, Order.class);

    /**
     * @param legio the local node
     * @param session the source of the selected map
     * @param out where results go
     */
    ComputeCommands(LegioNode legio, CommandSession session, ConsoleOutput out) {
        this.session = session;
        this.legio = legio;
        this.out = out;
    }

    /** {@code fill}, {@code total}, {@code top}, {@code where}, {@code nodes}. */
    CommandGroup group() {
        return new CommandGroup(
                "Compute (map \"" + ORDERS + "\"; tasks run on members with compute enabled)",
                new Fill(),
                new Total(),
                new Top(),
                new WhereCommand(),
                new Nodes());
    }

    @Command(name = "fill", description = "replace the orders with <count> generated ones (same seed, same orders)")
    final class Fill implements ConsoleCommand {
        @Parameters(index = "0", paramLabel = "<count>", description = "number of orders, at least 1")
        int count;

        @Option(
                names = "--seed",
                paramLabel = "<n>",
                description = "seed of the generator (default: ${DEFAULT-VALUE})",
                defaultValue = "" + DEFAULT_SEED)
        long seed;

        /** {@code fill <count> <seed>}, the older form of {@code --seed}. */
        @Parameters(index = "1", arity = "0..1", hidden = true)
        Long positionalSeed;

        @Override
        public void run() throws InterruptedException, ExecutionException {
            fill(count, positionalSeed != null ? positionalSeed : seed, out);
        }
    }

    @Command(name = "total", description = "total amount and each member's share, computed where the orders are")
    final class Total implements ConsoleCommand {
        @Override
        public void run() throws InterruptedException, ExecutionException, TimeoutException {
            total(out);
        }
    }

    @Command(name = "top", description = "the <n> cities with the highest amount (map/reduce)")
    final class Top implements ConsoleCommand {
        @Parameters(paramLabel = "<n>", description = "number of cities, at least 1")
        int n;

        @Override
        public void run() throws InterruptedException, ExecutionException, TimeoutException {
            top(n, out);
        }
    }

    @Command(name = "where", description = "read a key on its primary member")
    final class WhereCommand implements ConsoleCommand {
        @Parameters(index = "0", paramLabel = "[<map>] <key>")
        String first;

        @Parameters(index = "1", arity = "0..1", hidden = true)
        String second;

        @Override
        public void run() throws InterruptedException, ExecutionException, TimeoutException {
            String map = second == null ? session.currentMap() : first;
            if (map == null || map.isEmpty())
                throw new IllegalArgumentException("specify a map or select one with use <map>");
            where(map, second == null ? first : second, out);
        }
    }

    @Command(name = "nodes", description = "a task on every data member: processors, heap, local entries")
    final class Nodes implements ConsoleCommand {
        @Parameters(arity = "0..1", paramLabel = "<map>")
        String map;

        @Override
        public void run() throws InterruptedException, ExecutionException, TimeoutException {
            nodes(map == null ? session.currentMap() : map, out);
        }
    }

    /** Replaces the content of {@value #ORDERS} with {@code count} generated orders. */
    private void fill(int count, long seed, ConsoleOutput out) throws InterruptedException, ExecutionException {
        if (count < 1) {
            throw new IllegalArgumentException("<count> must be at least 1");
        }
        long start = System.nanoTime();
        List<Order> orders = OrderGenerator.generate(count, seed);
        LegioMap<String, Order> map = legio.memberMap(ORDERS);
        map.clear();
        try (ExecutorService writers = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> done = new ArrayList<>();
            for (int w = 0; w < WRITERS; w++) {
                List<Order> slice = orders.subList(count * w / WRITERS, count * (w + 1) / WRITERS);
                done.add(writers.submit(() -> slice.forEach(o -> map.put(o.id(), o))));
            }
            for (Future<?> f : done) {
                f.get();
            }
        }
        out.println(number(count) + " orders written to map " + out.name(ORDERS) + " in " + millis(start) + " ms (seed "
                + seed + "), e.g. " + orders.get(0));
    }

    /** Total amount and number of orders, computed on each partition's primary. */
    private void total(ConsoleOutput out) throws InterruptedException, ExecutionException, TimeoutException {
        long start = System.nanoTime();
        Applications apps = deployTasks();
        Totals totals = await(legio.executor()
                .aggregate(ORDERS, apps.mapper(tasks.application(), ComputeTasks.totalsMapper()), Totals::plus));
        long elapsed = millis(start);
        if (totals == null || totals.orders() == 0) {
            out.println("map " + out.name(ORDERS) + " is empty: type fill <n> first");
            return;
        }
        List<Share> shares = new ArrayList<>();
        for (CompletableFuture<Share> f : legio.executor()
                .broadcast(apps.task(tasks.application(), ComputeTasks.shareTask(ORDERS)))
                .values()) {
            var share = await(f);
            if (!share.member().lite()) shares.add(share);
        }
        shares.sort(Comparator.comparing(s -> s.member().toString()));
        out.println("total: " + number(totals.orders()) + " orders, " + euros(totals.amount()) + " EUR, average "
                + euros(totals.amount().divide(BigDecimal.valueOf(totals.orders()), 2, RoundingMode.HALF_EVEN))
                + " EUR, in " + elapsed + " ms: " + totals.partitions() + " partitions computed on "
                + plural(shares.size(), "data member") + ", only their " + totals.partitions()
                + " partial results crossed the network");
        for (Share s : shares) {
            out.println("  " + out.name(s.member()) + ": " + number(s.orders()) + " orders, " + euros(s.amount())
                    + " EUR (" + percent(s.orders(), totals.orders()) + " of the orders), summed on that member");
        }
    }

    /** The {@code n} cities with the highest amount; per-city partial maps merged here. */
    private void top(int n, ConsoleOutput out) throws InterruptedException, ExecutionException, TimeoutException {
        if (n < 1) {
            throw new IllegalArgumentException("<n> must be at least 1");
        }
        long start = System.nanoTime();
        Applications apps = deployTasks();
        Cities cities = await(legio.executor()
                .aggregate(ORDERS, apps.mapper(tasks.application(), ComputeTasks.citiesMapper()), Cities::plus));
        long elapsed = millis(start);
        if (cities == null || cities.byCity().isEmpty()) {
            out.println("map " + out.name(ORDERS) + " is empty: type fill <n> first");
            return;
        }
        List<Map.Entry<String, CityTotal>> ranked = cities.byCity().entrySet().stream()
                .sorted((a, b) -> {
                    int byAmount = b.getValue().amount().compareTo(a.getValue().amount());
                    return byAmount != 0 ? byAmount : a.getKey().compareTo(b.getKey());
                })
                .limit(n)
                .toList();
        out.println("top " + ranked.size() + " of " + cities.byCity().size() + " cities by amount, in " + elapsed
                + " ms over " + cities.partitions() + " partitions:");
        int rank = 1;
        for (Map.Entry<String, CityTotal> e : ranked) {
            out.println("  " + rank++ + ". " + out.name(e.getKey()) + ": "
                    + euros(e.getValue().amount()) + " EUR, "
                    + plural(e.getValue().orders(), "order"));
        }
    }

    /** Reads {@code key} of map {@code map} on its primary. */
    private void where(String map, String key, ConsoleOutput out)
            throws InterruptedException, ExecutionException, TimeoutException {
        long start = System.nanoTime();
        Applications apps = deployTasks();
        Where where = await(legio.executor()
                .submitToKeyOwner(map, key, apps.task(tasks.application(), ComputeTasks.whereTask(map, key))));
        out.println(out.name(key) + " is on " + out.name(where.member())
                + (where.member().equals(legio.localMember()) ? " (this node)" : "")
                + ": read there without a network call, value = " + (where.value() == null ? "(null)" : where.value())
                + " ("
                + millis(start) + " ms)");
    }

    /** One line per executor, from a task broadcast to all of them. */
    private void nodes(String map, ConsoleOutput out)
            throws InterruptedException, ExecutionException, TimeoutException {
        Applications apps = deployTasks();
        Map<Member, CompletableFuture<NodeInfo>> futures =
                legio.executor().broadcast(apps.task(tasks.application(), ComputeTasks.nodeTask(map, ORDERS)));
        for (CompletableFuture<NodeInfo> f : futures.values()) {
            NodeInfo node = await(f);
            out.println(out.name(node.member())
                    + (node.member().equals(legio.localMember()) ? " (this node)" : "")
                    + ": " + plural(node.processors(), "processor") + ", heap " + (node.heapUsed() >> 20) + " / "
                    + (node.heapMax() >> 20) + " MiB, primary for "
                    + (map == null || ORDERS.equals(map)
                            ? ""
                            : plural(node.mapEntries(), "entry", "entries") + " of " + out.name(map) + " and ")
                    + number(node.orderEntries()) + " of " + out.name(ORDERS));
        }
    }

    /**
     * Ships {@link ComputeTasks} to the cluster, a no-op when this version is already there: once
     * per command, so that a cluster restarted under a running console gets the classes again. A
     * new version replaces the console's older ones ({@link TaskClasses#deploy}).
     */
    private Applications deployTasks() {
        Applications applications = legio.applications();
        tasks.deploy(applications);
        return applications;
    }

    // --- Formatting -------------------------------------------------------------------------

    private static <T> T await(CompletableFuture<T> future)
            throws InterruptedException, ExecutionException, TimeoutException {
        try {
            return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new TimeoutException("no answer within " + TIMEOUT_SECONDS + " s");
        }
    }

    private static long millis(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    /** {@code 1 order}, {@code 2,000 orders}: the count grouped by thousands, the noun in the plural when not 1. */
    static String plural(long n, String noun) {
        return plural(n, noun, noun + "s");
    }

    /** {@code 1 entry}, {@code 3 entries}. */
    static String plural(long n, String one, String many) {
        return number(n) + " " + (n == 1 ? one : many);
    }

    /** {@code 1,234,567}, grouped the same way whatever the default locale. */
    static String number(long n) {
        return String.format(Locale.ROOT, "%,d", n);
    }

    /** {@code 1,234,567.89}. */
    static String euros(BigDecimal amount) {
        return String.format(Locale.ROOT, "%,.2f", amount);
    }

    private static String percent(long part, long whole) {
        return String.format(Locale.ROOT, "%.1f %%", 100.0 * part / whole);
    }
}
