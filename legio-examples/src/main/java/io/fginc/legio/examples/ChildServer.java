package io.fginc.legio.examples;

import io.fginc.legio.server.LegioServer;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * A real {@code legio-server} in a JVM of its own, configured by environment variables only, as in
 * production. {@link #kill()} kills it at once ({@code kill -9}). It never outlives the demo's JVM.
 */
public final class ChildServer {
    private final Process process;

    private ChildServer(Process process) {
        this.process = process;
    }

    /** Free ports of 127.0.0.1, for the members and their HTTP API. */
    public static int[] ports(int count) {
        return FreePorts.free(count);
    }

    /** Starts the server without waiting for it to answer. */
    public static ChildServer start(Map<String, String> settings) throws IOException {
        List<String> command = ChildNode.command(ChildServer.class);
        var builder = new ProcessBuilder(command)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.environment().keySet().removeIf(name -> name.startsWith("LEGIO_"));
        builder.environment().putAll(settings);
        return new ChildServer(builder.start());
    }

    public boolean isAlive() {
        return process.isAlive();
    }

    public void kill() throws InterruptedException {
        process.destroyForcibly();
        if (!process.waitFor(Await.TIMEOUT.toSeconds(), TimeUnit.SECONDS))
            throw new IllegalStateException("The server still runs after kill -9");
    }

    /** The child JVM: the server, stopped when the demo's JVM ends. */
    public static void main(String[] args) throws Exception {
        ProcessHandle.current()
                .parent()
                .orElseThrow()
                .onExit()
                .thenRun(() -> Runtime.getRuntime().halt(1));
        LegioServer.main(args);
    }
}
