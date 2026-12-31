package io.fginc.legio.nuntius;

import static io.fginc.legio.nuntius.Nuntius.option;

import io.fginc.legio.operations.OperatorReports;
import java.io.IOException;
import java.util.Locale;
import java.util.Objects;

record RemoteReports(Nuntius client) implements OperatorReports {
    private static String wire(Enum<?> value) {
        return value.name().toLowerCase(Locale.ROOT);
    }

    private String get(String path) throws IOException, InterruptedException {
        return client.required("GET", path, null, null);
    }

    public String info(Format format) throws IOException, InterruptedException {
        return get(format == Format.JSON ? "/info" : "/info?format=text");
    }

    public String cluster(View view, Format format) throws IOException, InterruptedException {
        return get("/cluster/" + wire(view) + "?format=" + wire(format));
    }

    public String attribute(String key, Format format) throws IOException, InterruptedException {
        return get("/cluster/attribute?format=" + wire(format) + option("key", Objects.requireNonNull(key)));
    }

    public String persistence(Format format) throws IOException, InterruptedException {
        return get("/cluster/persistence?format=" + wire(format));
    }

    public String maintenance(String target, MaintenanceAction action, Format format)
            throws IOException, InterruptedException {
        String value = action == MaintenanceAction.STATUS ? null : wire(action);
        action.validateTarget(target);
        return client.required(
                value == null || action == MaintenanceAction.PREVIEW ? "GET" : "PUT",
                "/cluster/maintenance?format=" + wire(format) + option("key", target) + option("value", value),
                null,
                null);
    }

    public String restart(String target, String heap, Format format) throws IOException, InterruptedException {
        MaintenanceAction.RESTART.validateTarget(target);
        return client.required(
                "PUT",
                "/cluster/maintenance?format=" + wire(format) + option("key", target) + option("value", "restart")
                        + option("heap", Objects.requireNonNull(heap)),
                null,
                null);
    }

    public Progress datasets(String id, Format format) throws IOException, InterruptedException {
        return client.datasets("/api/datasets/jobs?format=" + wire(format) + option("id", id));
    }

    public String outcome(String id, Format format) throws IOException, InterruptedException {
        return get("/api/datasets/outcome?format=" + wire(format) + option("id", Objects.requireNonNull(id)));
    }
}
