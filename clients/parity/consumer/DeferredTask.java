package example;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;
import java.util.concurrent.TimeUnit;

/** Remain in the cluster until a second client releases the job. */
public final class DeferredTask implements Mandatum<String> {
    private static final long serialVersionUID = 1L;

    public String call(TaskContext context) throws InterruptedException {
        var signals = context.<String, String>map("handover");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        while (signals.get("release") == null) {
            if (System.nanoTime() >= deadline) throw new IllegalStateException("Timed out waiting for release");
            Thread.sleep(25);
        }
        return "Paris\nété";
    }
}
