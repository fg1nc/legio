package app.pricing;

import io.fginc.legio.batch.DurableBatch;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/// Shocks one position. When `calls` is set, writes each index to that file, then waits from
/// `blocked` on for the file `calls + ".open"`.
public record Scenario(long shock, String calls, long blocked) implements DurableBatch.Function<Long> {
    public Scenario(long shock) {
        this(shock, null, 0);
    }

    @Override
    public Long apply(long index, DurableBatch.Sources sources) throws Exception {
        if (!Scenario.class.getClassLoader().getName().equals("legio-frozen")) {
            throw new AssertionError("The class of the member was used");
        }
        if (calls != null) {
            Files.writeString(
                    Path.of(calls),
                    index + "\n",
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
            while (index >= blocked && !Files.exists(Path.of(calls + ".open"))) Thread.sleep(20);
        }
        var positions = sources.<String, Position>map("positions");
        var position = positions.get("p" + index % positions.size());
        return position.amount() * shock * Rates.percent() / 100;
    }
}
