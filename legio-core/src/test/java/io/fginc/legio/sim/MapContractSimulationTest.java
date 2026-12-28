package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioMap;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The {@code java.util.Map} / {@code ConcurrentMap} contract of {@code LegioMap} on a healthy cluster,
 * including values whose serialized form is not unique: conditional operations compare them with
 * {@code equals}, and {@code compute} ends.
 */
class MapContractSimulationTest {

    /** A plain Serializable value (not a record): goes through Java serialization. */
    static final class Cart implements Serializable {
        private static final long serialVersionUID = 1;
        final HashSet<String> items = new HashSet<>();

        @Override
        public boolean equals(Object o) {
            return o instanceof Cart c && c.items.equals(items);
        }

        @Override
        public int hashCode() {
            return items.hashCode();
        }
    }

    static final class Stopped extends RuntimeException {
        private static final long serialVersionUID = 1;
    }

    @Test
    void computeOnAJavaSerializedValueHoldingAHashSet() {
        try (var sim = Simulation.builder(3).build()) {
            LegioMap<String, Cart> map = sim.start().map("carts");
            Cart cart = new Cart();
            cart.items.addAll(List.of("a", "b", "c"));
            map.put("k", cart);
            assertEquals(cart, map.get("k"));
            AtomicInteger calls = new AtomicInteger();
            boolean spun = false;
            try {
                map.compute("k", (k, c) -> {
                    if (calls.incrementAndGet() > 200) {
                        throw new Stopped();
                    }
                    Cart next = new Cart();
                    next.items.addAll(c.items);
                    next.items.add("d");
                    return next;
                });
            } catch (Stopped e) {
                spun = true;
            }
            assertFalse(spun, "compute never ends: replace(k, get(k), v) fails " + calls.get() + " times in a row");
            assertEquals(1, calls.get());
        }
    }

    @Test
    void conditionalOperationsOnAJavaSerializedValueHoldingAHashSet() {
        try (var sim = Simulation.builder(3).build()) {
            LegioMap<String, Cart> map = sim.start().map("carts");
            Cart cart = new Cart();
            cart.items.addAll(List.of("a", "b", "c"));
            map.put("k", cart);
            Cart read = map.get("k");
            assertTrue(map.replace("k", read, read), "replace(k, get(k), v) on an unchanged entry");
            assertTrue(map.remove("k", map.get("k")), "remove(k, get(k)) on an unchanged entry");
        }
    }

    @Test
    void removeWithAnEqualSetInAnotherOrder() {
        try (var sim = Simulation.builder(3).build()) {
            LegioMap<String, Set<String>> map = sim.start().map("sets");
            map.put("k", new LinkedHashSet<>(List.of("a", "b")));
            Set<String> same = new LinkedHashSet<>(List.of("b", "a"));
            assertEquals(same, map.get("k"));
            assertTrue(map.containsValue(same));
            assertTrue(map.remove("k", same), "remove(k, v) with a value equal to the stored one");
        }
    }

    @Test
    void viewsAndBulkOperations() {
        try (var sim = Simulation.builder(4).build()) {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            LegioMap<String, Integer> map = a.map("m");
            Map<String, Integer> model = new HashMap<>();
            for (int i = 0; i < 50; i++) {
                model.put("k" + i, i);
            }
            map.putAll(model);
            assertEquals(50, map.size());
            assertEquals(model, map);
            assertEquals(map, model);
            assertEquals(model.hashCode(), map.hashCode());
            assertEquals(model.keySet(), map.keySet());
            assertEquals(
                    new ArrayList<>(model.values()).stream().sorted().toList(),
                    map.values().stream().sorted().toList());
            assertTrue(map.containsValue(7));
            assertFalse(map.containsValue(70));
            assertFalse(map.containsValue(null));
            assertFalse(map.containsKey("zz"));

            assertTrue(map.keySet().remove("k1"));
            assertFalse(map.containsKey("k1"));
            assertFalse(map.keySet().remove("k1"));
            assertTrue(map.values().remove(2));
            assertFalse(map.containsKey("k2"));
            assertTrue(map.entrySet().remove(Map.entry("k3", 3)));
            assertFalse(map.containsKey("k3"));
            assertFalse(map.entrySet().remove(Map.entry("k4", 999)));
            assertTrue(map.containsKey("k4"));
            assertTrue(map.keySet().removeIf(k -> k.equals("k5")));
            assertFalse(map.containsKey("k5"));
            assertTrue(map.entrySet().removeIf(e -> e.getValue() == 6));
            assertFalse(map.containsKey("k6"));
            assertTrue(map.values().removeAll(List.of(7, 8)));
            assertEquals(43, map.size());
            assertTrue(map.keySet().retainAll(Set.of("k10", "k11", "k12")));
            assertEquals(3, map.size());

            map.replaceAll((k, v) -> v * 2);
            assertEquals(20, map.get("k10"));
            assertNull(map.compute("k10", (k, v) -> null));
            assertFalse(map.containsKey("k10"));
            assertNull(map.compute("absent", (k, v) -> null));
            assertEquals(5, map.compute("new", (k, v) -> v == null ? 5 : v + 1));
            assertEquals(6, map.compute("new", (k, v) -> v == null ? 5 : v + 1));
            assertNull(map.computeIfPresent("absent", (k, v) -> 1));
            assertNull(map.computeIfPresent("new", (k, v) -> null));
            assertFalse(map.containsKey("new"));
            assertEquals(9, map.computeIfAbsent("cia", k -> 9));
            assertEquals(9, map.computeIfAbsent("cia", k -> 10));
            assertNull(map.computeIfAbsent("cia2", k -> null));
            assertFalse(map.containsKey("cia2"));
            assertNull(map.merge("k11", 1, (x, y) -> null));
            assertFalse(map.containsKey("k11"));
            assertEquals(1, map.merge("mm", 1, Integer::sum));
            assertEquals(2, map.merge("mm", 1, Integer::sum));
            assertEquals(24, map.getOrDefault("k12", -1));
            assertEquals(-1, map.getOrDefault("nope", -1));
            assertNull(map.putIfAbsent("pia", 1));
            assertEquals(1, map.putIfAbsent("pia", 2));
            assertNull(map.replace("nope", 1));
            assertEquals(1, map.replace("pia", 3));
            assertFalse(map.replace("pia", 99, 4));
            assertTrue(map.replace("pia", 3, 4));
            assertFalse(map.remove("pia", 99));
            assertTrue(map.remove("pia", 4));
            assertNull(map.remove("pia"));
            assertNull(map.put("p", 1));
            assertEquals(1, map.put("p", 2));
            assertEquals(2, map.remove("p"));

            var it = map.entrySet().iterator();
            int n = 0;
            while (it.hasNext()) {
                it.next();
                it.remove();
                n++;
            }
            assertEquals(3, n);
            assertTrue(map.isEmpty());
            assertEquals(0, map.size());
            map.put("x", 1);
            map.keySet().clear();
            assertTrue(map.isEmpty());
            map.put("x", 1);
            map.values().clear();
            assertTrue(map.isEmpty());
            map.put("x", 1);
            map.clear();
            assertTrue(map.isEmpty());
            assertNull(map.get("x"));
            assertNull(map.put("x", 2), "put after clear answers no previous value");
            assertEquals(2, b.<String, Integer>map("m").get("x"));
        }
    }
}
