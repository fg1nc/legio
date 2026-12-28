package io.fginc.legio.python;

import io.fginc.legio.spi.TaskRuntime;
import org.graalvm.polyglot.Context;

/** A fresh interpreter per script. The last expression is returned as text. */
public final class GraalPython implements TaskRuntime<String> {
    /** Creates a Python task runtime for execution on members with GraalPy installed. */
    public GraalPython() {}

    @Override
    public String execute(String source, byte[] input) {
        try (Context context = Context.newBuilder("python")
                .option("engine.WarnInterpreterOnly", "false")
                .build()) {
            context.getBindings("python")
                    .putMember("payload", new String(input, java.nio.charset.StandardCharsets.UTF_8));
            return context.eval("python", source).toString();
        }
    }
}
