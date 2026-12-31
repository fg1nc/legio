package example;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;

/** Wait for the process to be killed on the first attempt. Report the new owner on replay. */
public final class RecoveringTask implements Mandatum<String> {
    private static final long serialVersionUID = 1L;

    @Override
    public String call(TaskContext context) throws InterruptedException {
        var owner = context.member().uuid();
        if (owner.equals("victim")) {
            context.<String, String>map("task-signals").put("running", owner);
            Thread.sleep(90_000);
        }
        return owner;
    }
}
