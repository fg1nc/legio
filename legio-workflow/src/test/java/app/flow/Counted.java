package app.flow;

import io.fginc.legio.workflow.BatchInputs;
import io.fginc.legio.workflow.BatchTask;
import java.util.concurrent.atomic.AtomicInteger;

/// Counts its instances.
public record Counted(int value) implements BatchTask<Integer> {
    public static final AtomicInteger CREATED = new AtomicInteger();

    public Counted {
        CREATED.incrementAndGet();
    }

    @Override
    public Integer apply(long index, BatchInputs in) {
        return value;
    }
}
