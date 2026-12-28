package io.fginc.legio.render;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.operations.ComputeWire;
import io.fginc.legio.operations.DetachedBatches.DurableProgress;
import io.fginc.legio.operations.DetachedBatches.Margin;
import io.fginc.legio.operations.DetachedBatches.Protection;
import java.util.List;
import org.junit.jupiter.api.Test;

class BatchProgressTest {
    private static final Protection WITHOUT_C = new Protection(2, 0, 3, List.of("C"), 2);

    private static DurableProgress batch(long saved, long unsaved, long written) {
        return new DurableProgress(
                "cloture-42", "RUNNING", "B", 2, 0, 100_000, saved, unsaved, 12, 436, written, 7, "results", WITHOUT_C);
    }

    @Test
    void showsWhatIsSavedAndWhatAStopWouldCost() {
        assertEquals("""
                cloture-42  RUNNING on B, attempt 2
                  saved       61 440 of 100 000 (61 %)   on two disks, survives a full stop
                  at risk     180                        computed, not saved yet: recomputed if B stops
                  failed      12                         the function threw, kept as rows
                  redone      up to 436                  computed again after an interruption
                  protection  2 copies, 2 of 3 voters (C absent): no further loss tolerated""", ComputeRenderer.progress(batch(61_440, 180, 0), null, false));
        String copying = ComputeRenderer.progress(batch(100_000, 0, 512), "disk full", false);
        assertTrue(copying.contains("written     512 of 100 000             copied to results"), copying);
        assertTrue(copying.endsWith("error       disk full"), copying);
        String silent = ComputeRenderer.progress(batch(61_440, -1, -1), null, true);
        assertTrue(silent.contains("\"unsaved\":null,\"failed\":12,\"redone\":436,\"written\":null"), silent);
        assertTrue(silent.contains("\"margin\":\"NO_MARGIN\""), silent);
    }

    @Test
    void aBatchNeedsAMajorityOfVotersAndTwoMachines() {
        assertEquals(Margin.PROTECTED, new Protection(2, 0, 3, List.of(), 3).margin());
        assertEquals(Margin.NO_MARGIN, WITHOUT_C.margin());
        assertEquals(Margin.NO_MARGIN, new Protection(2, 4, 3, List.of(), 3).margin(), "copies are missing");
        assertEquals(Margin.NO_MARGIN, new Protection(2, 0, 3, List.of(), 2).margin(), "two machines keep data");
        assertEquals(Margin.WAITING, new Protection(2, 0, 3, List.of("B", "C"), 3).margin());
        assertEquals(Margin.WAITING, new Protection(2, 0, 3, List.of(), 1).margin());
        assertEquals(Margin.PROTECTED, new Protection(2, 0, 5, List.of("E"), 4).margin());
    }

    @Test
    void travelsUnchanged() {
        var batch = batch(61_440, -1, -1);
        assertEquals(batch, ComputeWire.durableProgress(ComputeWire.encode(batch)));
    }
}
