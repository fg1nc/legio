package io.fginc.legio.python;

import io.fginc.legio.spi.TaskRuntime;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * One CPython process per invocation. Arrow IPC streams cross the process boundary.
 * Use files so neither pipe backpressure nor blocked reads can prevent cancellation.
 *
 * <p>The process runs isolated ({@code python3 -I}: neither the current directory, nor
 * {@code PYTHON*} variables, nor the user's site-packages are on its path), in a private temporary
 * directory, with a reduced environment ({@link #childEnvironment}): the node's {@code LEGIO_*}
 * settings and secrets never reach it. pyarrow and pandas must be installed for the interpreter
 * itself (system or virtual environment; {@code LEGIO_PYTHON} names it), not with {@code pip --user}.
 */
public final class ArrowPython implements TaskRuntime<byte[]> {
    private final String executable;

    /** Runs {@code LEGIO_PYTHON}, by default {@code python3}. */
    public ArrowPython() {
        this(null);
    }

    /** Runs this interpreter; {@code null} for {@code LEGIO_PYTHON}, by default {@code python3}. */
    ArrowPython(String executable) {
        this.executable = executable;
    }

    private static final String WORKER = """
        import sys, pyarrow as pa
        import pandas as pd, numpy as np
        source, src, dest = sys.argv[1:]
        with open(src, 'rb') as f:
            table = pa.ipc.open_stream(f).read_all() if f.peek(1) else pa.table({})
        with open(source, encoding='utf8') as script:
            exec(compile(script.read(), source, 'exec'))
        with pa.ipc.new_stream(dest, result.schema) as writer:
            writer.write_table(result)
        """;

    /**
     * The variables a Python process keeps: the search path, the locale, the time zone, the
     * temporary directory and the few Windows needs to start. Nothing else, so no secret.
     */
    static Map<String, String> childEnvironment(Map<String, String> parent) {
        var kept = new TreeMap<String, String>();
        for (var entry : parent.entrySet()) {
            String name = entry.getKey().toUpperCase(Locale.ROOT);
            if (KEPT.contains(name) || name.startsWith("LC_")) kept.put(entry.getKey(), entry.getValue());
        }
        return kept;
    }

    private static final Set<String> KEPT = Set.of(
            "PATH", "HOME", "LANG", "TZ", "TMPDIR", "TEMP", "TMP", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "PATHEXT");

    @Override
    public byte[] execute(String source, byte[] input) throws IOException, InterruptedException {
        var dir = Files.createTempDirectory("legio-arrow");
        var script = dir.resolve("task.py");
        var src = dir.resolve("in.arrow");
        var dest = dir.resolve("out.arrow");
        var err = dir.resolve("stderr");
        try {
            Files.writeString(script, source);
            Files.write(src, input);
            String executable =
                    this.executable != null ? this.executable : System.getenv().getOrDefault("LEGIO_PYTHON", "python3");
            var builder = new ProcessBuilder(
                            executable, "-I", "-c", WORKER, script.toString(), src.toString(), dest.toString())
                    .directory(dir.toFile())
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .redirectError(err.toFile());
            Map<String, String> environment = builder.environment();
            Map<String, String> kept = childEnvironment(environment);
            environment.clear();
            environment.putAll(kept);
            var process = builder.start();
            try {
                if (process.waitFor() != 0) throw new IOException("Python: " + Files.readString(err));
                return Files.readAllBytes(dest);
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
        } finally {
            for (var path : List.of(script, src, dest, err, dir)) Files.deleteIfExists(path);
        }
    }
}
