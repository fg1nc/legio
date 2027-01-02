package io.fginc.legio.examples.compute;

import io.fginc.legio.AffinityKey;
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.PartitionMapper;
import io.fginc.legio.batch.SimulationSeed;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * A Monte Carlo Value at Risk computed where the positions live: the business case of grid
 * computing. A portfolio of 10,000 positions (stocks, call options, bonds) is spread over three data
 * members; each member revalues its own positions under 4,000 market scenarios, on all its cores,
 * and sends back one profit-and-loss vector per portfolio; the application, a lite member, adds the
 * vectors, sorts them and reads the 99% VaR and the 97.5% Expected Shortfall in the tail.
 *
 * <p>Three ideas make it work:
 *
 * <ul>
 *   <li><b>Compute next to the data.</b> {@link ClusterExecutor#aggregate} runs the revaluation on
 *       the primary of each partition: the positions never cross the network.
 *   <li><b>Scenarios are not sent, they are regenerated.</b> They come from a fixed seed, with
 *       {@link SplittableRandom} and {@link StrictMath}: every JVM computes the same scenarios, to the
 *       bit, so each node builds them once instead of receiving them.
 *   <li><b>Exact sums.</b> Each position's P&amp;L is rounded to the cent and added as a {@code long}:
 *       integer addition does not depend on its order, so the cluster and a single thread find the
 *       same VaR to the cent, and so does a run that loses a node.
 * </ul>
 *
 * <p>What you should see: where the 10,000 positions live; the distributed VaR, then the same
 * computation in one thread of the application, identical, with both times; then a node in its own
 * JVM, made slow on purpose, killed in the middle of the computation, and the VaR unchanged.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=var}.
 */
public final class VarDemo {

    static final int PORTFOLIOS = 25;
    static final int POSITIONS_PER_PORTFOLIO = 400;
    private static final int POSITIONS = PORTFOLIOS * POSITIONS_PER_PORTFOLIO;
    private static final int SCENARIOS = 4_000;
    /** The seed every node draws the scenarios from: the only thing they need to agree on. */
    private static final long SEED = 20_261_221L;

    /** Revaluations started by the nodes of this JVM: the demo kills a node once the run is under way. */
    private static final AtomicInteger STARTED = new AtomicInteger();

    private VarDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("var");
    }

    public static void run(DemoOutput out) throws Exception {
        // Four slots: three data members, the third in a JVM of its own so that it can be killed,
        // and the application, a lite member that stores nothing and submits the computation.
        try (DemoCluster cluster = DemoCluster.withSlots(4)) {
            LegioNode data1 = cluster.start(0);
            LegioNode data2 = cluster.start(1);
            ChildNode data3 = cluster.startInChildJvm(2);
            LegioNode app = cluster.start(3, config -> config.liteMember(true));
            cluster.awaitMembers(4, data1, data2, app);

            LegioMap<PositionKey, Position> positions = app.memberMap("positions");
            loadPortfolio(out, app, positions, data3);

            long[] distributed = distributedRun(out, app);
            localRun(out, positions, distributed);
            nodeKilled(out, app, data3, distributed);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // 1. The data: 10,000 positions, each portfolio in one partition
    // ---------------------------------------------------------------------------------------------

    /**
     * The key of a position. Its {@link AffinityKey} is the portfolio: every position of a portfolio
     * lands in the same partition, so one task revalues a whole portfolio and sends back one vector.
     */
    record PositionKey(String portfolio, int id) implements AffinityKey {
        @Override
        public Object affinityKey() {
            return portfolio;
        }
    }

    enum Kind {
        STOCK,
        CALL,
        BOND
    }

    /**
     * A position: {@code quantity} shares of a stock, calls on a stock ({@code strike}, {@code maturity}
     * in years), or a bond's nominal ({@code coupon} paid every year until {@code maturity}).
     */
    record Position(Kind kind, int stock, double quantity, double strike, double maturity, double coupon) {}

    /** Same positions in insertion order for both the direct and the detached calculation. */
    static Map<PositionKey, Position> portfolio() {
        var random = new SplittableRandom(42);
        var book = new LinkedHashMap<PositionKey, Position>();
        for (int p = 0; p < PORTFOLIOS; p++) {
            for (int i = 0; i < POSITIONS_PER_PORTFOLIO; i++) {
                book.put(new PositionKey("PF-" + p, i), randomPosition(random));
            }
        }
        return book;
    }

    private static void loadPortfolio(
            DemoOutput out, LegioNode app, LegioMap<PositionKey, Position> positions, ChildNode data3) {
        out.step(String.format(
                Locale.ROOT,
                "the portfolio: %,d positions in %d portfolios, written by the application, stored by the data members",
                POSITIONS,
                PORTFOLIOS));
        Map<Kind, Integer> kinds = new HashMap<>();
        double value = 0;
        for (var entry : portfolio().entrySet()) {
            Position position = entry.getValue();
            positions.put(entry.getKey(), position);
            kinds.merge(position.kind(), 1, Integer::sum);
            value += Market.value(position, Scenario.BASE);
        }
        out.printf(
                "  %,d stocks, %,d call options, %,d bonds on %d stocks and one yield curve, worth %,.0f today",
                kinds.get(Kind.STOCK), kinds.get(Kind.CALL), kinds.get(Kind.BOND), Market.STOCKS, value);
        Expect.that(positions.size() == POSITIONS, "every position stored");

        // Where they are: each data member counts the positions it is primary for.
        Map<Member, CompletableFuture<Integer>> held = app.executor()
                .broadcast(ctx -> ctx.<PositionKey, Position>map("positions")
                        .localKeySet()
                        .size());
        held.forEach((member, count) ->
                out.printf("  %s%s: %,d positions", member, data3.is(member) ? " (own JVM)" : "", count.join()));
        Expect.that(
                held.size() == 4
                        && held.get(app.localMember()).join() == 0
                        && held.values().stream().filter(n -> n.join() > 0).count() == 3,
                "three data members hold positions");
        Expect.that(
                held.entrySet().stream()
                        .anyMatch(e -> data3.is(e.getKey()) && e.getValue().join() > 0),
                "the node in its own JVM holds positions");
    }

    private static Position randomPosition(SplittableRandom random) {
        int stock = random.nextInt(Market.STOCKS);
        double draw = random.nextDouble();
        if (draw < 0.5) {
            return new Position(Kind.STOCK, stock, 100 * (1 + random.nextInt(50)) * sign(random), 0, 0, 0);
        }
        if (draw < 0.7) {
            double moneyness = 0.8 + 0.4 * random.nextDouble();
            double[] maturities = {0.25, 0.5, 1, 2};
            return new Position(
                    Kind.CALL,
                    stock,
                    100 * (1 + random.nextInt(20)) * sign(random),
                    Math.round(Market.spot(stock) * moneyness),
                    maturities[random.nextInt(maturities.length)],
                    0);
        }
        return new Position(
                Kind.BOND,
                0,
                1_000 * (1 + random.nextInt(100)),
                0,
                1 + random.nextInt(10),
                0.02 + 0.0025 * random.nextInt(12));
    }

    private static int sign(SplittableRandom random) {
        return random.nextDouble() < 0.8 ? 1 : -1; // mostly long, some short positions
    }

    // ---------------------------------------------------------------------------------------------
    // 2. The distributed computation
    // ---------------------------------------------------------------------------------------------

    /**
     * The task sent to each partition's primary. It captures nothing: the scenarios are rebuilt by
     * the node from {@link #SEED}, so the task is a few hundred bytes, whatever the scenario count.
     */
    private static final PartitionMapper<PositionKey, Position, PnlVector> REVALUE = entries -> {
        STARTED.incrementAndGet();
        return PnlVector.of(entries.map(Map.Entry::getValue), true); // every core of the node
    };

    private static long[] distributedRun(DemoOutput out, LegioNode app) {
        out.step(String.format(
                Locale.ROOT,
                "distributed: each data member revalues its positions under %,d scenarios on all its cores,"
                        + " the application adds the vectors",
                SCENARIOS));
        long start = System.nanoTime();
        PnlVector total =
                app.executor().aggregate("positions", REVALUE, PnlVector::plus).join();
        long millis = (System.nanoTime() - start) / 1_000_000;

        out.printf(
                "  %d P&L vectors of %,d scenarios came back (%,d KiB), one per portfolio; the %,d positions stayed where they are",
                total.portfolios(), SCENARIOS, (long) total.portfolios() * SCENARIOS * Long.BYTES / 1024, POSITIONS);
        Expect.that(total.portfolios() == PORTFOLIOS, "one vector per portfolio: the affinity keys grouped them");
        long[] pnl = total.cents();
        report(out, pnl, millis);
        return pnl;
    }

    private static void localRun(DemoOutput out, LegioMap<PositionKey, Position> positions, long[] distributed) {
        out.step("check: the same computation in one thread of the application, every position read first");
        long start = System.nanoTime();
        Map<PositionKey, Position> copy = new HashMap<>(positions); // 10,000 positions over the network
        long read = (System.nanoTime() - start) / 1_000_000;
        long[] local = PnlVector.of(copy.values().stream(), false).cents();
        long millis = (System.nanoTime() - start) / 1_000_000;
        out.printf("  %,d positions read in %d ms", copy.size(), read);
        report(out, local, millis);
        out.println("  the three data members of this demo share this machine's cores: on separate machines,"
                + " each one brings its own");
        Expect.that(Arrays.equals(local, distributed), "the cluster and one thread find the same P&L, to the cent");
        out.println("  identical to the distributed result, scenario by scenario, to the cent");
    }

    private static void nodeKilled(DemoOutput out, LegioNode app, ChildNode data3, long[] distributed)
            throws Exception {
        out.step("a node is killed (kill -9 of its JVM) in the middle of the computation");
        out.println(
                "  the node in its own JVM is made slow (it waits before each portfolio): the kill finds it computing");
        // The revaluation takes a few hundred milliseconds: on an idle machine, the node in its own JVM
        // could send all its vectors back before the kill reaches it, and nothing would be lost. So that
        // the kill finds it computing, whatever the speed of the machine, it stalls on its portfolios.
        STARTED.set(0);
        long start = System.nanoTime();
        CompletableFuture<PnlVector> run = app.executor()
                .aggregate("positions", stallingOutside(ProcessHandle.current().pid()), PnlVector::plus);
        Await.until("the revaluation to be under way", () -> STARTED.get() > 0);
        data3.kill();
        Expect.that(!run.isDone(), "the node died during the computation");
        out.println(
                "  the member in its own JVM is gone: its portfolios are computed again on their backups, now primaries");

        PnlVector total = run.get(60, TimeUnit.SECONDS);
        report(out, total.cents(), (System.nanoTime() - start) / 1_000_000);
        Expect.that(total.portfolios() == PORTFOLIOS, "each portfolio counted once, none twice");
        Expect.that(Arrays.equals(total.cents(), distributed), "the VaR is unchanged by the loss of a node");
        out.println("  same P&L, same VaR: each portfolio counted exactly once, though a node died");
    }

    /**
     * {@link #REVALUE}, except in a JVM other than {@code demoJvm} (the process id of this demo): there,
     * each portfolio waits a minute before its revaluation, so the node in its own JVM is still
     * computing when it is killed. Its backups, in this JVM, revalue the same portfolios at full speed.
     */
    private static PartitionMapper<PositionKey, Position, PnlVector> stallingOutside(long demoJvm) {
        return entries -> {
            if (ProcessHandle.current().pid() != demoJvm) {
                Thread.sleep(Duration.ofMinutes(1)); // never ends: the kill comes first
            }
            return REVALUE.map(entries);
        };
    }

    /** The 99% VaR and the 97.5% Expected Shortfall of a P&amp;L vector, in the tail of its losses. */
    record Risk(long varCents, long esCents) {}

    static Risk risk(long[] pnl) {
        long[] losses = Arrays.stream(pnl).map(c -> -c).sorted().toArray(); // smallest loss first
        // VaR 99%: the loss exceeded in only 1% of the scenarios.
        long var = losses[(int) Math.ceil(0.99 * SCENARIOS) - 1];
        // Expected Shortfall 97.5%: the mean loss of the worst 2.5% of the scenarios.
        int tail = (int) (0.025 * SCENARIOS);
        long es = Arrays.stream(losses, SCENARIOS - tail, SCENARIOS).sum() / tail;
        return new Risk(var, es);
    }

    private static void report(DemoOutput out, long[] pnl, long millis) {
        Risk risk = risk(pnl);
        out.printf(
                "  VaR 99%%: %,.2f   ES 97.5%%: %,.2f   (one day, %,d scenarios, %d ms)",
                risk.varCents() / 100.0, risk.esCents() / 100.0, SCENARIOS, millis);
        Expect.that(
                risk.esCents() >= risk.varCents() && risk.varCents() > 0,
                "the expected shortfall lies beyond the VaR, both losses");
    }

    // ---------------------------------------------------------------------------------------------
    // 3. The revaluation: the same code on every node
    // ---------------------------------------------------------------------------------------------

    /**
     * One P&amp;L per scenario, in cents, for {@code portfolios} portfolios added together. It travels
     * as a {@code byte[]}, a type Legio writes natively: 8 bytes per scenario.
     */
    record PnlVector(int portfolios, byte[] bytes) {

        /**
         * Revalues {@code positions} under every scenario; {@code null} for none (an empty partition).
         * With {@code parallel}, the scenarios are shared among the cores of this JVM.
         */
        static PnlVector of(Stream<Position> positions, boolean parallel) {
            Position[] book = positions.toArray(Position[]::new);
            if (book.length == 0) {
                return null;
            }
            Scenario[] scenarios = Scenario.all();
            double[] today = new double[book.length];
            for (int i = 0; i < book.length; i++) {
                today[i] = Market.value(book[i], Scenario.BASE);
            }
            long[] cents = new long[SCENARIOS];
            IntStream range = IntStream.range(0, SCENARIOS);
            (parallel ? range.parallel() : range).forEach(s -> {
                long sum = 0;
                for (int i = 0; i < book.length; i++) {
                    // rounded to the cent, added as an integer: the order of the additions does not matter
                    sum += Math.round((Market.value(book[i], scenarios[s]) - today[i]) * 100);
                }
                cents[s] = sum;
            });
            return new PnlVector(1, encode(cents));
        }

        /** The reducer: vectors added scenario by scenario. */
        PnlVector plus(PnlVector other) {
            long[] sum = cents();
            long[] added = other.cents();
            for (int s = 0; s < sum.length; s++) {
                sum[s] += added[s];
            }
            return new PnlVector(portfolios + other.portfolios, encode(sum));
        }

        long[] cents() {
            long[] cents = new long[bytes.length / Long.BYTES];
            ByteBuffer.wrap(bytes).asLongBuffer().get(cents);
            return cents;
        }

        private static byte[] encode(long[] cents) {
            ByteBuffer buffer = ByteBuffer.allocate(cents.length * Long.BYTES);
            buffer.asLongBuffer().put(cents);
            return buffer.array();
        }
    }

    /**
     * One day of the market: the price of each stock and the yield curve, moved from today's. Every
     * function here uses {@link StrictMath}, whose results are the same on every JVM ({@code Math} may
     * use faster instructions that differ in the last bit): each node finds the same scenarios.
     *
     * @param spots the price of each stock
     * @param rates the zero rate at each point of {@link Market#TENORS}
     * @param discounts the discount factor of each whole year, 0 to 10, for the bonds
     */
    record Scenario(double[] spots, double[] rates, double[] discounts) {

        static final Scenario BASE = moved(new double[Market.STOCKS], new double[Market.TENORS.length]);

        /** The scenarios of this JVM, drawn once from {@link #SEED} and kept: nobody sends them. */
        private static final Map<Long, Scenario[]> DRAWN = new ConcurrentHashMap<>();

        static Scenario[] all() {
            return DRAWN.computeIfAbsent(SEED, seed -> {
                var simulation = new SimulationSeed(seed);
                Scenario[] scenarios = new Scenario[SCENARIOS];
                for (int s = 0; s < SCENARIOS; s++) {
                    scenarios[s] = draw(new SplittableRandom(simulation.forIndex(s))); // one stream per scenario
                }
                return scenarios;
            });
        }

        /**
         * A market factor drives every stock, a level factor the whole curve, and a common volatility
         * draw (a Student t with 4 degrees of freedom) gives the fat tails of real markets.
         */
        private static Scenario draw(SplittableRandom random) {
            double chi2 = 0;
            for (int i = 0; i < 4; i++) {
                double g = gaussian(random);
                chi2 += g * g;
            }
            double fat = StrictMath.sqrt(2 / chi2); // sqrt((4 - 2) / chi2): unit variance
            double market = gaussian(random);
            double[] returns = new double[Market.STOCKS];
            for (int i = 0; i < Market.STOCKS; i++) {
                double beta = 0.5 + 0.04 * i;
                double daily = Market.vol(i) / StrictMath.sqrt(252);
                returns[i] = fat * daily * (beta * market + StrictMath.sqrt(1 - beta * beta) * gaussian(random));
            }
            double level = gaussian(random);
            double[] shifts = new double[Market.TENORS.length];
            for (int k = 0; k < shifts.length; k++) {
                shifts[k] = fat * 0.0006 * (0.8 * level + 0.6 * gaussian(random)); // about 6 bp a day
            }
            return moved(returns, shifts);
        }

        /** Today's market moved by a log-return per stock and a shift per point of the curve. */
        private static Scenario moved(double[] returns, double[] shifts) {
            double[] spots = new double[Market.STOCKS];
            for (int i = 0; i < spots.length; i++) {
                spots[i] = Market.spot(i) * StrictMath.exp(returns[i]);
            }
            double[] rates = new double[Market.TENORS.length];
            for (int k = 0; k < rates.length; k++) {
                rates[k] = Market.ZERO_RATES[k] + shifts[k];
            }
            Scenario partial = new Scenario(spots, rates, null);
            double[] discounts = new double[11];
            for (int year = 0; year < discounts.length; year++) {
                discounts[year] = StrictMath.exp(-partial.rate(year) * year);
            }
            return new Scenario(spots, rates, discounts);
        }

        /** The zero rate at {@code years}, interpolated linearly on the curve (flat beyond its ends). */
        double rate(double years) {
            int k = 1;
            while (k < Market.TENORS.length - 1 && Market.TENORS[k] < years) {
                k++;
            }
            double[] tenors = Market.TENORS;
            double w = StrictMath.min(1, StrictMath.max(0, (years - tenors[k - 1]) / (tenors[k] - tenors[k - 1])));
            return rates[k - 1] + w * (rates[k] - rates[k - 1]);
        }

        /** Box-Muller, with {@link StrictMath}. */
        private static double gaussian(SplittableRandom random) {
            double u = 1 - random.nextDouble(); // in (0, 1]
            return StrictMath.sqrt(-2 * StrictMath.log(u)) * StrictMath.cos(2 * StrictMath.PI * random.nextDouble());
        }
    }

    /** Today's market, known by the code of every node, and the pricing of the three kinds of position. */
    static final class Market {

        static final int STOCKS = 10;
        static final double[] TENORS = {1, 2, 5, 10, 30};
        static final double[] ZERO_RATES = {0.030, 0.031, 0.033, 0.036, 0.039};

        private Market() {}

        static double spot(int stock) {
            return 50 + 15 * stock;
        }

        /** Annual volatility of a stock, also the implied volatility of its options. */
        static double vol(int stock) {
            return 0.20 + 0.02 * stock;
        }

        /** The value of {@code position} in {@code scenario}: a full revaluation, not an approximation. */
        static double value(Position position, Scenario scenario) {
            double spot = scenario.spots()[position.stock()];
            return switch (position.kind()) {
                case STOCK -> position.quantity() * spot;
                case CALL -> {
                    double years = position.maturity();
                    yield position.quantity()
                            * call(spot, position.strike(), years, scenario.rate(years), vol(position.stock()));
                }
                case BOND -> {
                    int maturity = (int) position.maturity();
                    double value = scenario.discounts()[maturity]; // the nominal, paid back at maturity
                    for (int year = 1; year <= maturity; year++) {
                        value += position.coupon() * scenario.discounts()[year];
                    }
                    yield position.quantity() * value;
                }
            };
        }

        /** Black-Scholes price of a European call. */
        private static double call(double spot, double strike, double years, double rate, double vol) {
            double sd = vol * StrictMath.sqrt(years);
            double d1 = (StrictMath.log(spot / strike) + (rate + vol * vol / 2) * years) / sd;
            double d2 = d1 - sd;
            return spot * normal(d1) - strike * StrictMath.exp(-rate * years) * normal(d2);
        }

        /** The standard normal distribution function (Zelen and Severo, error under 1e-7). */
        private static double normal(double x) {
            double t = 1 / (1 + 0.2316419 * StrictMath.abs(x));
            double poly =
                    t * (0.319381530 + t * (-0.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429))));
            double tail = StrictMath.exp(-x * x / 2) / StrictMath.sqrt(2 * StrictMath.PI) * poly;
            return x >= 0 ? 1 - tail : tail;
        }
    }
}
