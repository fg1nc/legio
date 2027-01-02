package io.fginc.legio.examples.compute;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.examples.compute.DetachedVar.Contribution;
import io.fginc.legio.examples.compute.VarDemo.PnlVector;
import io.fginc.legio.examples.compute.VarDemo.Risk;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DetachedVarTest {
    @Test
    void referenceIsStableToTheCent() {
        var book = VarDemo.portfolio();
        assertEquals(10_000, book.size());
        var pnl = PnlVector.of(book.values().stream(), false).cents();
        assertEquals(4_000, pnl.length);
        assertEquals(new Risk(3_921_127_420L, 4_098_770_584L), VarDemo.risk(pnl));
    }

    @Test
    void aReplayedPortfolioCannotReplaceAMissingOne() {
        var vector = new PnlVector(1, new byte[Long.BYTES]);
        var first = new Contribution(Set.of("PF-0"), vector);
        var second = new Contribution(Set.of("PF-1"), vector);
        var combined = first.plus(second);
        assertEquals(Set.of("PF-0", "PF-1"), combined.portfolios());
        assertThrows(IllegalStateException.class, () -> combined.plus(first));
    }
}
