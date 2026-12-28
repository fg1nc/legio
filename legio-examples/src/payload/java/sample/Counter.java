package sample;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;

/** Each deployed application has its own static counter. */
public final class Counter implements Mandatum<Integer> {
    private static final java.util.concurrent.atomic.AtomicInteger CALLS =
            new java.util.concurrent.atomic.AtomicInteger();

    public Integer call(TaskContext context) {
        return CALLS.incrementAndGet();
    }
}
