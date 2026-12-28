package io.fginc.legio.console;

import io.fginc.legio.LegioMap;
import io.fginc.legio.Mandatum;
import io.fginc.legio.Member;
import io.fginc.legio.PartitionMapper;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

/**
 * The code that {@link ComputeCommands} runs on the data members, and the results it sends back.
 * A member does not need the console's classes: the console ships this class, its nested records
 * and {@link Order} as an application ({@link TaskClasses}), and wraps every task in it.
 *
 * <p>Keep this class self-contained: it may use {@code java.*}, the {@code io.fginc.legio} API and
 * {@link Order}, nothing else of the console, or a member without the console fails with a
 * {@link NoClassDefFoundError}. Map names are parameters for the same reason.
 */
final class ComputeTasks {

    private ComputeTasks() {}

    /** Orders and amount of one partition, or of several added together. */
    record Totals(int partitions, long orders, BigDecimal amount) {
        Totals plus(Totals other) {
            return new Totals(partitions + other.partitions, orders + other.orders, amount.add(other.amount));
        }
    }

    /** Orders and amount of one city. */
    record CityTotal(long orders, BigDecimal amount) {
        CityTotal plus(CityTotal other) {
            return new CityTotal(orders + other.orders, amount.add(other.amount));
        }
    }

    /** Per-city totals of one partition, or of several merged. */
    record Cities(int partitions, Map<String, CityTotal> byCity) {
        Cities plus(Cities other) {
            Map<String, CityTotal> merged = new HashMap<>(byCity);
            other.byCity.forEach((city, total) -> merged.merge(city, total, CityTotal::plus));
            return new Cities(partitions + other.partitions, merged);
        }
    }

    /** The orders a member is primary for, summed on that member. */
    record Share(Member member, long orders, BigDecimal amount) {}

    /** Where a {@code where} task ran and the value it read there. */
    record Where(Member member, String value) {}

    /** What {@code nodes} reports for one node. */
    record NodeInfo(Member member, int processors, long heapUsed, long heapMax, long mapEntries, long orderEntries) {}

    /** Number of orders and amount of one partition of the orders map. */
    static PartitionMapper<String, Order, Totals> totalsMapper() {
        return entries -> entries.map(Map.Entry::getValue)
                .reduce(
                        new Totals(1, 0, BigDecimal.ZERO),
                        (t, o) -> new Totals(1, t.orders() + 1, t.amount().add(o.amount())),
                        (a, b) -> new Totals(
                                1, a.orders() + b.orders(), a.amount().add(b.amount())));
    }

    /** Per-city totals of one partition of the orders map. */
    static PartitionMapper<String, Order, Cities> citiesMapper() {
        return entries -> {
            Map<String, CityTotal> byCity = new HashMap<>();
            entries.forEach(e -> byCity.merge(
                    e.getValue().city(), new CityTotal(1, e.getValue().amount()), CityTotal::plus));
            return new Cities(1, byCity);
        };
    }

    /** The orders of map {@code ordersMap} this member is primary for, summed here. */
    static Mandatum<Share> shareTask(String ordersMap) {
        return ctx -> {
            LegioMap<String, Order> orders = ctx.map(ordersMap);
            long count = 0;
            BigDecimal amount = BigDecimal.ZERO;
            for (String key : orders.localKeySet()) {
                Order order = orders.get(key); // this member is the key's primary: no network call
                if (order != null) {
                    count++;
                    amount = amount.add(order.amount());
                }
            }
            return new Share(ctx.member(), count, amount);
        };
    }

    /** Reads {@code key} of map {@code map}; meant to run on the key's primary. */
    static Mandatum<Where> whereTask(String map, String key) {
        return ctx -> new Where(ctx.member(), ctx.<String, String>map(map).get(key));
    }

    /** Processors, heap and local entries of maps {@code map} and {@code ordersMap} of this member. */
    static Mandatum<NodeInfo> nodeTask(String map, String ordersMap) {
        return ctx -> {
            Runtime runtime = Runtime.getRuntime();
            return new NodeInfo(
                    ctx.member(),
                    runtime.availableProcessors(),
                    runtime.totalMemory() - runtime.freeMemory(),
                    runtime.maxMemory(),
                    map == null || map.equals(ordersMap)
                            ? 0
                            : ctx.map(map).localKeySet().size(),
                    ctx.map(ordersMap).localKeySet().size());
        };
    }
}
