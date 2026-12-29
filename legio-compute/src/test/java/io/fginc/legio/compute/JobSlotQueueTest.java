package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class JobSlotQueueTest {
    @Test
    void aBatchBacklogCannotMonopolizeTheNextSlots() {
        var waiting = new JobSlotQueue();
        var grants = new ArrayList<Integer>();
        for (int i = 0; i < 100; i++) {
            int index = i;
            waiting.add("batch", () -> grants.add(index));
        }
        waiting.add("closing", () -> grants.add(100));
        waiting.add("calls", () -> grants.add(101));
        waiting.poll().run();
        waiting.add("batch", () -> grants.add(102));
        waiting.poll().run();
        waiting.poll().run();
        waiting.poll().run();
        assertEquals(List.of(0, 100, 101, 1), grants);
    }

    @Test
    void rotatesBusyJobsAndRejoinsAtTheTailAfterDraining() {
        var waiting = new JobSlotQueue();
        var grants = new ArrayList<Integer>();
        waiting.add("a", () -> grants.add(1));
        waiting.add("a", () -> grants.add(3));
        waiting.add("b", () -> grants.add(2));
        waiting.add("b", () -> grants.add(4));
        for (int i = 0; i < 3; i++) waiting.poll().run();
        waiting.add("a", () -> grants.add(5));
        waiting.poll().run();
        waiting.poll().run();
        assertEquals(List.of(1, 2, 3, 4, 5), grants);
        assertNull(waiting.poll());
    }
}
