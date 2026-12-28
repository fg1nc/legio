package io.fginc.legio.sim;

import static io.fginc.legio.query.Predicates.and;
import static io.fginc.legio.query.Predicates.between;
import static io.fginc.legio.query.Predicates.equal;
import static io.fginc.legio.query.Predicates.greaterOrEqual;
import static io.fginc.legio.query.Predicates.greaterThan;
import static io.fginc.legio.query.Predicates.in;
import static io.fginc.legio.query.Predicates.lessOrEqual;
import static io.fginc.legio.query.Predicates.lessThan;
import static io.fginc.legio.query.Predicates.not;
import static io.fginc.legio.query.Predicates.notEqual;
import static io.fginc.legio.query.Predicates.or;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapConfig.IndexType;
import io.fginc.legio.Projection;
import io.fginc.legio.Redundancy;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.query.Aggregators;
import io.fginc.legio.query.Predicates;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * Distributed queries on simulated nodes: predicates, projections and aggregations give what the
 * same computation gives on a local copy, with and without indexes, and stay complete while members
 * crash and partitions migrate, over many seeds ({@link Seeds}).
 */
class SimulatedQueryTest {

    /** A value with attributes of several kinds; public so that its accessors are found. */
    public record Person(String name, String city, int age, long savings, Address address) {}

    public record Address(String street, int zip) {}

    private static final List<String> CITIES = List.of("Paris", "Lyon", "Lille", "Nantes", "Brest");

    /** Entries a counting predicate was tested on, on every member (they share this JVM). */
    private static final AtomicInteger TESTED = new AtomicInteger();

    /** "people" has indexes, "plain" the same entries without. */
    private static final UnaryOperator<LegioConfig.Builder> INDEXED = c -> c.map(
            "people",
            MapConfig.builder()
                    .index("city", IndexType.HASH)
                    .index("age", IndexType.SORTED)
                    .index("address.zip", IndexType.SORTED)
                    .index("__key", IndexType.SORTED)
                    .build());

    static Person person(int i) {
        return new Person(
                "p" + i,
                CITIES.get(i % CITIES.size()),
                (i * 7) % 90,
                i * 1000L,
                i % 11 == 0 ? null : new Address("street " + i, 10_000 + i % 50));
    }

    @Test
    void queriesGiveWhatALocalCopyGivesWithAndWithoutIndexes() {
        try (var sim = Simulation.builder(21).nodes(INDEXED).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            LegioMap<Integer, Person> people = a.map("people");
            LegioMap<Integer, Person> plain = a.map("plain");
            Map<Integer, Person> local = new HashMap<>();
            for (int i = 0; i < 400; i++) {
                people.put(i, person(i));
                plain.put(i, person(i));
                local.put(i, person(i));
            }
            sim.runFor(Duration.ofSeconds(2)); // the members build their indexes

            List<EntryPredicate<Integer, Person>> predicates = List.of(
                    Predicates.all(),
                    equal("city", "Lyon"),
                    equal("age", 42L),
                    equal("age", 42.0),
                    in("city", "Paris", "Brest", "Nowhere"),
                    greaterThan("age", 80),
                    greaterOrEqual("age", 80),
                    lessThan("age", 3),
                    between("age", 10, 20),
                    between("age", 20, 10),
                    between("address.zip", 10_010, 10_012),
                    equal("address.street", "street 7"),
                    and(equal("city", "Paris"), between("age", 30, 60)),
                    and(equal("city", "Paris"), (id, p) -> p.savings() > 100_000),
                    or(equal("city", "Lille"), lessThan("age", 5)),
                    or(equal("city", "Lille"), (id, p) -> p.age() == 3),
                    not(equal("city", "Paris")),
                    notEqual("address.zip", 10_001),
                    between("__key", 100, 110),
                    greaterThan("city", "M"),
                    equal("age", "42"),
                    (id, p) -> p.name().endsWith("7"));
            for (EntryPredicate<Integer, Person> predicate : predicates) {
                Map<Integer, Person> expected = new TreeMap<>();
                for (Map.Entry<Integer, Person> e : local.entrySet()) {
                    if (test(predicate, e.getKey(), e.getValue())) {
                        expected.put(e.getKey(), e.getValue());
                    }
                }
                for (LegioMap<Integer, Person> map : List.of(people, plain)) {
                    String what = map.name() + " " + predicate;
                    assertEquals(expected.keySet(), new HashSet<>(map.keySet(predicate)), what);
                    assertEquals(sorted(expected.values()), sorted(map.values(predicate)), what);
                    Map<Integer, Person> entries = new TreeMap<>();
                    map.entrySet(predicate).forEach(e -> entries.put(e.getKey(), e.getValue()));
                    assertEquals(expected, entries, what);
                    assertEquals((long) expected.size(), map.aggregate(Aggregators.count(), predicate), what);
                }
            }
        }
    }

    @Test
    void projectionsAndAggregationsRunOnTheMembers() {
        try (var sim = Simulation.builder(22).nodes(INDEXED).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<Integer, Person> people = b.map("people");
            List<Person> all = new ArrayList<>();
            for (int i = 0; i < 300; i++) {
                people.put(i, person(i));
                all.add(person(i));
            }
            List<String> names = people.project(Projection.attribute("name"), equal("city", "Nantes"));
            assertEquals(
                    all.stream()
                            .filter(p -> p.city().equals("Nantes"))
                            .map(Person::name)
                            .sorted()
                            .toList(),
                    names.stream().sorted().toList());
            List<String> labels = people.project((id, p) -> id + ":" + p.age());
            assertEquals(300, labels.size());
            assertTrue(labels.contains("7:49"));
            assertEquals(300, people.project(Projection.attribute("address")).size(), "null projections are kept");

            assertEquals(300L, people.aggregate(Aggregators.count()));
            assertEquals(
                    all.stream().mapToLong(Person::savings).sum(), people.aggregate(Aggregators.longSum("savings")));
            assertEquals(
                    all.stream().mapToInt(Person::age).sum(), people.aggregate(Aggregators.doubleSum("age")), 1e-9);
            assertEquals(
                    all.stream().mapToInt(Person::age).average().orElseThrow(),
                    people.aggregate(Aggregators.avg("age")),
                    1e-9);
            assertNull(people.aggregate(Aggregators.avg("age"), equal("city", "Nowhere")));
            assertEquals(0, people.<Integer>aggregate(Aggregators.min("age")));
            assertEquals(89, people.<Integer>aggregate(Aggregators.max("age")));
            assertEquals(Set.copyOf(CITIES), people.aggregate(Aggregators.distinct("city")));
            Map<String, Long> perCity = people.aggregate(Aggregators.groupBy("city", Aggregators.count()));
            assertEquals(all.stream().collect(Collectors.groupingBy(Person::city, Collectors.counting())), perCity);
            Map<String, Integer> oldestPerCity =
                    people.aggregate(Aggregators.groupBy("city", Aggregators.max("age")), greaterThan("age", 10));
            assertEquals(
                    all.stream()
                            .filter(p -> p.age() > 10)
                            .collect(Collectors.toMap(Person::city, Person::age, Math::max)),
                    oldestPerCity);
            assertEquals(
                    Set.of(10_000, 10_001),
                    people.aggregate(Aggregators.distinct("address.zip"), lessThan("address.zip", 10_002)));
            assertThrows(ArithmeticException.class, () -> people.aggregate(Aggregators.longSum("name")));
        }
    }

    /**
     * With an index, the members test the rest of the predicate only on the entries the index finds;
     * without, on every entry. Counted by a predicate that runs in this JVM, like the members.
     */
    @Test
    void anIndexNarrowsTheEntriesTheMembersTest() {
        try (var sim = Simulation.builder(25).nodes(INDEXED).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            LegioMap<Integer, Person> people = a.map("people");
            LegioMap<Integer, Person> plain = a.map("plain");
            for (int i = 0; i < 500; i++) {
                people.put(i, person(i));
                plain.put(i, person(i));
            }
            EntryPredicate<Integer, Person> counting = (id, p) -> TESTED.incrementAndGet() > 0;
            Map<String, Integer> tested = new TreeMap<>();
            for (LegioMap<Integer, Person> map : List.of(people, plain)) {
                for (var predicate : List.of(
                        and(counting, equal("city", "Lyon")),
                        and(counting, between("age", 10, 12)),
                        and(counting, or(equal("city", "Lyon"), equal("city", "Brest")), lessThan("age", 30)))) {
                    TESTED.set(0);
                    int found = map.keySet(predicate).size();
                    tested.put(map.name() + " " + found, TESTED.get());
                }
            }
            assertEquals(
                    Map.of(
                            "people 100",
                            100,
                            "people 16",
                            16,
                            "people 68",
                            68,
                            "plain 100",
                            500,
                            "plain 16",
                            500,
                            "plain 68",
                            500),
                    tested);
        }
    }

    /** An order with a {@code double} amount, as an application would write it. */
    public record Order(String customer, double amount) {}

    /** Maps named {@code <name>-hash}, {@code <name>-sorted} or plain, indexed on {@code path}. */
    private static UnaryOperator<LegioConfig.Builder> indexed(String name, String path) {
        return c -> c.map(
                        name + "-hash",
                        MapConfig.builder().index(path, IndexType.HASH).build())
                .map(
                        name + "-sorted",
                        MapConfig.builder().index(path, IndexType.SORTED).build());
    }

    /** The keys each predicate finds in the plain, hash-indexed and sorted-indexed copies, read from {@code node}. */
    private static <V> void assertFound(
            SimNode node, String name, Map<String, V> entries, Map<EntryPredicate<String, V>, Set<String>> expected) {
        for (var e : expected.entrySet()) {
            Set<String> scanned = new TreeSet<>();
            entries.forEach((k, v) -> {
                if (testAny(e.getKey(), k, v)) scanned.add(k);
            });
            assertEquals(new TreeSet<>(e.getValue()), scanned, "local " + name + " " + e.getKey());
            for (String index : List.of("", "-hash", "-sorted")) {
                LegioMap<String, V> map = node.map(name + index);
                assertEquals(scanned, new TreeSet<>(map.keySet(e.getKey())), map.name() + " " + e.getKey());
            }
        }
    }

    @Test
    void atomicNumbersMatchTheSameKeysWithAndWithoutAnIndex() {
        try (var sim = Simulation.builder(27).nodes(indexed("counters", "this")).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            long large = 9007199254740993L;
            Map<String, Object> numbers = Map.of(
                    "atomic",
                    new AtomicLong(large),
                    "integer",
                    new AtomicInteger(7),
                    "long",
                    large,
                    "smaller",
                    large - 1);
            for (String index : List.of("", "-hash", "-sorted")) {
                numbers.forEach(a.<String, Object>map("counters" + index)::put);
            }
            sim.runFor(Duration.ofSeconds(2));
            Map<EntryPredicate<String, Object>, Set<String>> expected = new LinkedHashMap<>();
            expected.put(equal("this", large), Set.of("atomic", "long"));
            expected.put(equal("this", new AtomicLong(large)), Set.of("atomic", "long"));
            expected.put(equal("this", 7), Set.of("integer"));
            expected.put(in("this", 7, large), Set.of("integer", "atomic", "long"));
            assertFound(b, "counters", numbers, expected);
        }
    }

    @Test
    void decimalConstantsMeetDoublesAtTheirNearestDoubleAndOtherNumbersExactly() {
        UnaryOperator<LegioConfig.Builder> config = c -> indexed("orders", "amount")
                .apply(indexed("numbers", "this")
                        .apply(indexed("doubles", "this").apply(c)));
        try (var sim = Simulation.builder(27).nodes(config).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            Map<String, Object> doubles = Map.<String, Object>of("a", 0.1, "b", 19.99, "c", 0.3);
            Map<String, Object> numbers = new TreeMap<>(doubles);
            numbers.put("tea", new BigDecimal("1.10"));
            numbers.put("exact", new BigDecimal("0.1"));
            numbers.put("finer", new BigDecimal("0.10000000000000000001"));
            numbers.put("float", 0.1f);
            numbers.put("lower", 9007199254740992L);
            numbers.put("upper", 9007199254740993L);
            numbers.put("sum", 0.1 + 0.2);
            Map<String, Order> orders = Map.of(
                    "o1", new Order("Ann", 0.1),
                    "o2", new Order("Bob", 19.99),
                    "o3", new Order("Cid", 0.3),
                    "o4", new Order("Dan", 12.5));
            for (String index : List.of("", "-hash", "-sorted")) {
                doubles.forEach(a.<String, Object>map("doubles" + index)::put);
                numbers.forEach(a.<String, Object>map("numbers" + index)::put);
                orders.forEach(a.<String, Order>map("orders" + index)::put);
            }
            sim.runFor(Duration.ofSeconds(2)); // the members build their indexes

            Map<EntryPredicate<String, Object>, Set<String>> onDoubles = new LinkedHashMap<>();
            onDoubles.put(equal("this", decimal("0.1")), Set.of("a"));
            onDoubles.put(equal("this", decimal("19.99")), Set.of("b"));
            onDoubles.put(lessOrEqual("this", decimal("0.1")), Set.of("a"));
            onDoubles.put(equal("this", decimal("0.30")), Set.of("c"));
            onDoubles.put(lessThan("this", decimal("0.3")), Set.of("a"));
            assertFound(b, "doubles", doubles, onDoubles);

            Map<EntryPredicate<String, Object>, Set<String>> onNumbers = new LinkedHashMap<>();
            // a double meets a decimal at its nearest double, as Java's == and < do
            onNumbers.put(equal("this", decimal("0.1")), Set.of("a", "exact"));
            onNumbers.put(lessOrEqual("this", decimal("0.1")), Set.of("a", "exact"));
            onNumbers.put(lessThan("this", decimal("0.3")), Set.of("a", "exact", "finer", "float"));
            onNumbers.put(between("this", decimal("0.1"), decimal("0.3")), Set.of("a", "c", "exact", "finer", "float"));
            onNumbers.put(
                    greaterThan("this", decimal("0.1")),
                    Set.of("b", "c", "tea", "finer", "float", "lower", "upper", "sum"));
            onNumbers.put(in("this", decimal("0.3"), decimal("19.99")), Set.of("b", "c"));
            onNumbers.put(equal("this", decimal("0.10000000000000000001")), Set.of("a", "finer"));
            // other numbers compare exactly, a long against a double too
            onNumbers.put(equal("this", decimal("1.10")), Set.of("tea"));
            onNumbers.put(equal("this", decimal("9007199254740993.0")), Set.of("upper"));
            onNumbers.put(
                    lessThan("this", decimal("9007199254740992.5")),
                    Set.of("a", "b", "c", "tea", "exact", "finer", "float", "lower", "sum"));
            onNumbers.put(equal("this", 0.1), Set.of("a"));
            onNumbers.put(equal("this", 9007199254740992.0), Set.of("lower"));
            assertFound(b, "numbers", numbers, onNumbers);

            Map<EntryPredicate<String, Order>, Set<String>> onOrders = new LinkedHashMap<>();
            onOrders.put(equal("amount", decimal("0.1")), Set.of("o1"));
            onOrders.put(equal("amount", decimal("19.99")), Set.of("o2"));
            onOrders.put(lessOrEqual("amount", decimal("0.1")), Set.of("o1"));
            onOrders.put(equal("amount", decimal("0.30")), Set.of("o3"));
            onOrders.put(lessThan("amount", decimal("0.3")), Set.of("o1"));
            onOrders.put(greaterOrEqual("amount", decimal("12.50")), Set.of("o2", "o4"));
            assertFound(b, "orders", orders, onOrders);
        }
    }

    private static BigDecimal decimal(String literal) {
        return new BigDecimal(literal);
    }

    @SuppressWarnings("unchecked")
    private static <V> boolean testAny(EntryPredicate<String, V> predicate, String key, V value) {
        try {
            return ((EntryPredicate<Object, Object>) (EntryPredicate<?, ?>) predicate).test(key, value);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    /** A key placed by its customer: stored behind an affinity header, read back as the key. */
    public record OrderKey(String id, String customer) implements io.fginc.legio.AffinityKey {
        @Override
        public Object affinityKey() {
            return customer;
        }
    }

    @Test
    void queriesSeeAffinityKeysAsTheApplicationWroteThem() {
        try (var sim = Simulation.builder(26)
                .nodes(c -> c.map(
                        "orders",
                        MapConfig.builder()
                                .index("__key.customer", IndexType.HASH)
                                .build()))
                .build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<OrderKey, Integer> orders = a.map("orders");
            for (int i = 0; i < 60; i++) {
                orders.put(new OrderKey("o" + i, "c" + (i % 6)), i);
            }
            Set<OrderKey> c1 = orders.keySet(equal("__key.customer", "c1"));
            assertEquals(10, c1.size());
            assertTrue(c1.contains(new OrderKey("o7", "c1")));
            assertEquals(
                    Set.of("o1", "o7"),
                    Set.copyOf(orders.project(
                            (k, v) -> k.id(), and(equal("__key.customer", "c1"), lessThan("this", 10)))));
            orders.entrySet(Predicates.all())
                    .forEach(e -> assertEquals("o" + e.getValue(), e.getKey().id()));
            assertEquals(
                    Set.of("c0", "c1", "c2", "c3", "c4", "c5"),
                    orders.aggregate(Aggregators.distinct("__key.customer")));
        }
    }

    @Test
    void indexesFollowWritesRemovalsExpiryAndClear() {
        try (var sim = Simulation.builder(23).nodes(INDEXED).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<Integer, Person> people = a.map("people");
            for (int i = 0; i < 100; i++) {
                people.put(i, person(i));
            }
            sim.runFor(Duration.ofSeconds(2));
            int lyon = people.keySet(equal("city", "Lyon")).size();
            people.put(1000, new Person("new", "Lyon", 30, 0, null));
            assertEquals(lyon + 1, people.keySet(equal("city", "Lyon")).size(), "a new entry is found");
            people.put(1000, new Person("new", "Paris", 30, 0, null));
            assertEquals(lyon, people.keySet(equal("city", "Lyon")).size(), "an updated entry moves");
            assertTrue(people.keySet(equal("city", "Paris")).contains(1000));
            people.remove(1000);
            assertTrue(!people.keySet(equal("city", "Paris")).contains(1000), "a removed entry goes");
            people.put(2000, new Person("short", "Lyon", 30, 0, null), Duration.ofSeconds(1));
            assertTrue(people.keySet(equal("city", "Lyon")).contains(2000));
            sim.runFor(Duration.ofSeconds(2));
            assertTrue(!people.keySet(equal("city", "Lyon")).contains(2000), "an expired entry is not found");
            people.<Boolean>executeOnKey(1, e -> {
                e.setValue(new Person("moved", "Brest", 1, 0, null));
                return true;
            });
            assertTrue(people.keySet(equal("city", "Brest")).contains(1), "a processor's write is indexed");
            people.clear();
            assertEquals(Set.of(), people.keySet(equal("city", "Brest")));
            people.put(5, person(5));
            assertEquals(Set.of(5), people.keySet(Predicates.all()));
        }
    }

    @Test
    void aFailingPredicateFailsTheQueryAndEncryptedMapsRefuseQueries() {
        try (var sim = Simulation.builder(24).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> numbers = a.map("numbers");
            for (int i = 0; i < 50; i++) {
                numbers.put("n" + i, i);
            }
            IllegalStateException thrown = assertThrows(
                    IllegalStateException.class,
                    () -> numbers.values((k, v) -> {
                        if (v == 17) throw new IllegalStateException("no 17");
                        return true;
                    }));
            assertEquals("no 17", thrown.getMessage());
            LegioException checked = assertThrows(
                    LegioException.class,
                    () -> numbers.keySet((k, v) -> {
                        throw new java.io.IOException("disk");
                    }));
            assertInstanceOf(java.io.IOException.class, checked.getCause());
            LegioException missing = assertThrows(LegioException.class, () -> numbers.values(equal("price", 3)));
            assertTrue(missing.getMessage().contains("price"), missing.getMessage());
            assertEquals(Set.of(), numbers.keySet(equal("this", "not a number")));
            assertEquals(Set.of("n3"), numbers.keySet(equal("this", 3)));
        }
        IllegalArgumentException refused = assertThrows(
                IllegalArgumentException.class,
                () -> MapConfig.builder()
                        .encrypted(true)
                        .index("a", IndexType.HASH)
                        .build());
        assertTrue(refused.getMessage().contains("encrypted"), refused.getMessage());
    }

    /**
     * Queries run in a loop while a member crashes at an instant drawn from the seed and another one
     * joins (partitions migrate both ways). The entries do not change: every query must return
     * exactly the expected entries, none missing, none twice, with or without index.
     */
    @Test
    void queriesStayCompleteWhileMembersCrashAndPartitionsMigrate() {
        Seeds.check(sim -> sim.nodes(INDEXED), SimulatedQueryTest::crashAndJoinDuringQueries);
    }

    private static void crashAndJoinDuringQueries(Simulation sim) {
        List<SimNode> nodes = new ArrayList<>(List.of(sim.start(), sim.start(), sim.start(), sim.start()));
        sim.awaitMembers(4, nodes.toArray(SimNode[]::new));
        SimulatedClusterTest.awaitRedundancy(sim, nodes.getFirst(), Redundancy.SAFE);
        SimNode client = nodes.getFirst();
        LegioMap<Integer, Person> people = client.map("people");
        LegioMap<Integer, Person> plain = client.map("plain");
        for (int i = 0; i < 300; i++) {
            people.set(i, person(i));
            plain.set(i, person(i));
        }
        Set<Integer> lyon = new HashSet<>();
        long ageSum = 0;
        for (int i = 0; i < 300; i++) {
            if (person(i).city().equals("Lyon")) lyon.add(i);
            ageSum += person(i).age();
        }
        long expectedAgeSum = ageSum;
        AtomicInteger rounds = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicInteger stop = new AtomicInteger();
        client.run("queries", () -> {
            try {
                while (stop.get() == 0) {
                    for (LegioMap<Integer, Person> map : List.of(people, plain)) {
                        Set<Integer> found = map.keySet(equal("city", "Lyon"));
                        if (!found.equals(lyon)) {
                            throw new AssertionError(map.name() + ": " + found.size() + " of " + lyon.size());
                        }
                        List<Integer> ages = map.project(Projection.attribute("age"));
                        if (ages.size() != 300) {
                            throw new AssertionError(map.name() + ": " + ages.size() + " projections");
                        }
                        long sum = map.aggregate(Aggregators.longSum("age"));
                        if (sum != expectedAgeSum) {
                            throw new AssertionError(map.name() + ": age sum " + sum);
                        }
                    }
                    rounds.incrementAndGet();
                }
            } catch (Throwable t) {
                failure.set(t);
            } finally {
                stop.set(2);
            }
        });
        sim.runFor(Duration.ofNanos(Math.floorMod(sim.seed() * 7919, 20_000) * 1000L));
        int before = rounds.get();
        nodes.getLast().crash();
        SimNode joining = sim.start();
        sim.await(
                "queries after the crash", () -> rounds.get() >= before + 3 || stop.get() == 2, Duration.ofMinutes(2));
        sim.awaitMembers(4, nodes.get(0), nodes.get(1), nodes.get(2), joining);
        int settled = rounds.get();
        sim.await(
                "queries after the join", () -> rounds.get() >= settled + 3 || stop.get() == 2, Duration.ofMinutes(2));
        stop.compareAndSet(0, 1);
        sim.await("queries stopped", () -> stop.get() == 2, Duration.ofMinutes(1));
        if (failure.get() != null) {
            throw new AssertionError("a query went wrong after " + rounds.get() + " rounds", failure.get());
        }
    }

    private static boolean test(EntryPredicate<Integer, Person> predicate, Integer key, Person value) {
        try {
            return predicate.test(key, value);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<String> sorted(java.util.Collection<Person> people) {
        return people.stream().map(Person::toString).sorted().toList();
    }
}
