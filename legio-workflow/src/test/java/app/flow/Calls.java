package app.flow;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/// Tells the test which indices are computed, and lets it hold them back.
public final class Calls {
    private Calls() {}

    /// Adds a line `step index` to the file `calls`, then waits, if `blocked`, for the file `calls.step.open`.
    static void record(String calls, String step, long index, boolean blocked)
            throws IOException, InterruptedException {
        if (!Calls.class.getClassLoader().getName().equals("legio-frozen")) {
            throw new AssertionError("The class of the member was used");
        }
        Files.writeString(
                Path.of(calls), step + " " + index + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        while (blocked && !Files.exists(Path.of(calls + "." + step + ".open"))) Thread.sleep(20);
    }
}
