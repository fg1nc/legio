package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.node.Node;
import io.fginc.legio.query.Aggregators;
import io.fginc.legio.query.Predicates;
import java.sql.Timestamp;
import java.util.List;
import org.junit.jupiter.api.Test;

class QuerySupportTest {
    private static LegioConfig.Builder isolated() {
        return LegioConfig.builder().multicast(false).persistIdentity(false).port(TestPorts.one());
    }

    @Test
    void theCallerAndPrimaryUseOneProvider() {
        MapQueries provider = QuerySupport.require();
        assertNull(QuerySupport.select(List.of()));
        assertSame(provider, QuerySupport.select(List.of(provider)));
        assertThrows(LegioException.class, () -> QuerySupport.select(List.of(provider, provider)));
    }

    @Test
    void primaryWithoutProviderRejectsAQueryButStillServesEntries() {
        try (var node = LegioNode.start(new Node(isolated().build(), null))) {
            var map = node.<String, String>memberMap("cities");
            map.put("fr", "Paris");
            var error = assertThrows(LegioException.class, () -> map.aggregate(Aggregators.count()));
            assertTrue(error.getMessage().contains("legio-query"), error.getMessage());
            assertEquals(1, map.entrySet().size());
        }
    }

    @Test
    void dynamicIndexesRebuildOverExistingEntriesAndInvalidateOnChange() {
        try (var node = LegioNode.start(isolated().build())) {
            var member = MemberContext.of(node);
            var map = node.<String, String>memberMap("cities");
            map.put("fr", "Paris");
            member.changeIndex("cities", "this", MapConfig.IndexType.HASH);
            assertEquals(1L, map.aggregate(Aggregators.count(), Predicates.equal("this", "Paris")));
            map.put("fr", "Lyon");
            assertEquals(0L, map.aggregate(Aggregators.count(), Predicates.equal("this", "Paris")));
            member.changeIndex("cities", "this", MapConfig.IndexType.SORTED);
            assertEquals(List.of("Lyon"), map.values(Predicates.lessThan("this", "Paris")));
            member.changeIndex("cities", "this", null);
            assertTrue(node.indexes("cities").isEmpty());
            assertEquals(List.of("Lyon"), map.values(Predicates.equal("this", "Lyon")));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> member.changeIndex("cities", "a..b", MapConfig.IndexType.HASH));
        }
    }

    @Test
    void primaryFiltersClassesCapturedByQueries() {
        Timestamp captured = new Timestamp(7);
        EntryPredicate<String, String> predicate = (k, v) -> captured.getTime() == 7;
        try (var node = LegioNode.start(isolated().build())) {
            var map = node.<String, String>memberMap("cities");
            map.put("fr", "Paris");
            var error = assertThrows(LegioException.class, () -> map.values(predicate));
            assertTrue(error.getMessage().contains("java.sql.Timestamp"), error.getMessage());
            assertEquals(1L, map.aggregate(Aggregators.count(), Predicates.equal("this", "Paris")));
        }
        try (var node = LegioNode.start(
                isolated().javaSerializationAllow("java.sql.Timestamp").build())) {
            var map = node.<String, String>memberMap("cities");
            map.put("fr", "Paris");
            assertEquals(List.of("Paris"), map.values(predicate));
        }
    }
}
