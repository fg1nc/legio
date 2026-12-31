package app;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;

/** A deployed or scheduled task: answers the member that ran it. */
public final class Tick implements Mandatum<String> {
    @Override
    public String call(TaskContext context) {
        return context.member().uuid();
    }
}
