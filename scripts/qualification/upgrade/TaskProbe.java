import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.operations.DurableTasks;
import java.net.URI;
import java.util.stream.Stream;

/** The 0.11 operation is separate so the earlier 0.9 to 0.10 rehearsal still compiles. */
final class TaskProbe {
    public static void main(String[] args) throws Exception {
        var servers = Stream.of(args[0].split(",")).map(URI::create).toList();
        try (var client = Nuntius.connect(servers, System.getenv("TOKEN"))) {
            var tasks = DurableTasks.on(client);
            String id = args[1];
            try {
                var receipt = tasks.submitTask(id, new Task(args[2], "app.Tick"));
                if (!receipt.created()) throw new AssertionError("Expected a fresh ID");
            } catch (UnsupportedCapabilityException missing) {
                if (!Capabilities.DURABLE_TASKS.equals(missing.capability())) throw missing;
                answer("unsupported");
                return;
            }
            for (int i = 0; i < 300; i++) {
                var status = tasks.taskStatus(id);
                if (status != null && status.state().equals("SUCCEEDED")) {
                    var value = tasks.readResult(id);
                    if (value == null || value.value().isBlank() || !value.equals(tasks.takeResult(id))
                            || tasks.taskStatus(id) != null) throw new AssertionError("Inconsistent result");
                    answer("ok");
                    return;
                }
                Thread.sleep(100);
            }
            throw new AssertionError("Task did not complete: " + tasks.taskStatus(id));
        }
    }

    private static void answer(String outcome) {
        System.out.println("@@" + Capabilities.DURABLE_TASKS + "\t" + outcome);
        System.out.println("@@");
    }
}
