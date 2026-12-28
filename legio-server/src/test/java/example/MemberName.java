package example;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;

/** Loaded only by the test application deployed by the member. */
public final class MemberName implements Mandatum<String> {
    private static final long serialVersionUID = 1L;

    public String call(TaskContext context) {
        return context.member().uuid();
    }
}
