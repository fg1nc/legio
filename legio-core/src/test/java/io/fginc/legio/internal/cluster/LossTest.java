package io.fginc.legio.internal.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.internal.cluster.PersistenceAttribute.Recovering;
import io.fginc.legio.internal.cluster.PersistenceAttribute.Running;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class LossTest {

    private final Member a = new Member("node_a.1-x", "fe80::1%en0", 5701, false);
    private final Member b = new Member("b", "10.0.0.2", 5702, false);

    @Test
    void theLossesTravelWithTheStateOfAMember() {
        var losses = List.of(
                new Loss("k-1", 12, List.of(a, b), Set.of(0, 7, 270)), new Loss("k-1", 12, List.of(b), Set.of(3)));
        for (PersistenceAttribute.State state : List.of(
                new Running(true, losses, 1, 2, 3),
                new Running(false, List.of(), 1, 2, 0),
                new Recovering(4, losses),
                new Recovering(0))) {
            assertEquals(
                    Optional.of(state),
                    PersistenceAttribute.of(Map.of(PersistenceAttribute.KEY, PersistenceAttribute.encode(state))));
        }
    }

    @Test
    void malformedLossesAreRefused() {
        for (String text : List.of("", "k", "k,1,AQ,b,h", "k,x,AQ,b,h,1", "k,1,?,b,h,1", "k,1,AQ,b,h,1;")) {
            assertThrows(IllegalArgumentException.class, () -> Loss.decode(text), text);
            assertEquals(
                    Optional.empty(),
                    PersistenceAttribute.of(Map.of(PersistenceAttribute.KEY, "running:1:2:3:lost=" + text)));
        }
    }

    @Test
    void theTextStaysWithinWhatARecordCarries() {
        Set<Integer> many = IntStream.range(0, 100_000).boxed().collect(Collectors.toSet());
        var losses = IntStream.range(0, 9)
                .mapToObj(i -> new Loss("k" + i, 1, List.of(b), many))
                .toList();
        String text = Loss.encode(losses);
        assertTrue(text.length() <= Loss.MAX_LENGTH);
        assertEquals(losses.subList(0, 3), Loss.decode(text));
    }
}
