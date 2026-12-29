package example;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;

/** Loaded only by the test application deployed by the member. Always fails with "boom". */
public final class FailingTask implements Mandatum<String> {
    private static final long serialVersionUID = 1L;

    public String call(TaskContext context) {
        throw new IllegalStateException("boom");
    }
}
