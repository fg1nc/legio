package io.fginc.legio.console;
/** A standalone class packaged in a test application. */
public final class ExampleTask implements io.fginc.legio.Mandatum<String> {
    private static final long serialVersionUID = 1L;

    public String call(io.fginc.legio.TaskContext context) {
        return "ran";
    }
}
