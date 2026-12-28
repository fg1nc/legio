package example;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;

/** Report the actual interruption of a deployed service to its caller. */
public final class WaitingTask implements Mandatum<String> {
    private static final long serialVersionUID = 1L;

    public String call(TaskContext context) throws InterruptedException {
        var signals = context.<String, String>map("signals");
        signals.put("state", "started");
        try {
            Thread.sleep(60_000);
            return "timed out";
        } catch (InterruptedException stopped) {
            signals.put("state", "stopped");
            throw stopped;
        }
    }
}
