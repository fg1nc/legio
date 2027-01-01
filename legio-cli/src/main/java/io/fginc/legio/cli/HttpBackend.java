package io.fginc.legio.cli;

import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpTimeoutException;
import java.nio.channels.UnresolvedAddressException;
import java.util.List;
import java.util.Map;

/** A single connection pool per shell, opened on the first remote command. */
final class HttpBackend implements LegioClient, AutoCloseable {
    static URI trusted(Map<String, String> env, String url) {
        for (String item : env.getOrDefault("LEGIO_MAINTENANCE_SERVERS", "").split(",")) {
            String trusted = item.strip();
            if (trusted.isEmpty()) continue;
            if (!trusted.endsWith("/")) trusted += "/";
            if (!trusted.equals(url)) continue;
            URI origin = URI.create(trusted);
            if (origin.getHost() != null
                    && origin.getUserInfo() == null
                    && origin.getQuery() == null
                    && origin.getFragment() == null
                    && origin.getRawPath().equals("/")
                    && ("https".equals(origin.getScheme())
                            || "http".equals(origin.getScheme())
                                    && List.of("127.0.0.1", "[::1]", "localhost")
                                            .contains(origin.getHost()))) return origin;
        }
        return null;
    }

    private final URI server;
    private final String token;
    private Nuntius client;
    private final java.util.Map<String, String> environment;

    HttpBackend(URI server, String token) {
        this(server, token, java.util.Map.of());
    }

    HttpBackend(URI server, String token, java.util.Map<String, String> environment) {
        this.environment = environment;
        this.server = server;
        this.token = token;
    }

    @Override
    public String logs(LogCommand command) throws IOException, InterruptedException {
        return command.remote(server, token, environment);
    }

    // Doctor collects the cluster and local views concurrently, including on a fresh shell.
    private synchronized Nuntius client() {
        if (client == null) client = Nuntius.connect(server, token);
        return client;
    }

    @Override
    public io.fginc.legio.api.Legio services() {
        return client();
    }

    @Override
    public io.fginc.legio.operations.OperatorReports reports() {
        return client().reports();
    }

    @Override
    public io.fginc.legio.operations.WorkflowFiles workflows() {
        return client().workflows();
    }

    @Override
    public synchronized void close() {
        if (client != null) client.close();
    }

    @Override
    public Failure describe(IOException error) {
        if (error instanceof HttpStatusException e) {
            boolean refused = e.statusCode() == 401 || e.statusCode() == 403;
            String body = e.body().strip();
            String hint = e.statusCode() == 401 && token == null ? " (set --token or LEGIO_TOKEN)" : "";
            String faults = e.statusCode() == 400 ? fileFaults(body) : null;
            if (faults != null) return new Failure(ExitCode.INVALID, faults);
            String job = e.statusCode() == 409 ? jobOutcome(body) : null;
            if (job != null) return new Failure(ExitCode.JOB_FAILED, job);
            return new Failure(
                    refused ? ExitCode.AUTH : ExitCode.SERVER,
                    "HTTP " + e.statusCode() + (body.isEmpty() ? "" : ": " + body) + hint);
        }
        if (error instanceof java.nio.file.FileSystemException)
            return new Failure(ExitCode.SERVER, "local file: " + error.getMessage());
        return new Failure(ExitCode.SERVER, "cannot reach " + server + ": " + reason(error));
    }

    /// What is to correct in a workflow file, one fault per line, or null for any other refusal.
    private static String fileFaults(String body) {
        try {
            var json = com.google.gson.JsonParser.parseString(body).getAsJsonObject();
            return json.has("problems") ? json.get("error").getAsString() : null;
        } catch (RuntimeException other) {
            return null;
        }
    }

    /// The error of a job that failed or was cancelled, as the server's `result` route reports it, or null
    /// for any other conflict.
    private static String jobOutcome(String body) {
        try {
            var json = com.google.gson.JsonParser.parseString(body);
            if (!json.isJsonObject()
                    || !(json.getAsJsonObject().get("error") instanceof com.google.gson.JsonPrimitive e)) return null;
            String error = e.getAsString();
            var state = json.getAsJsonObject().get("jobState");
            if (state != null) {
                if (!state.isJsonPrimitive()) return null;
                return switch (state.getAsString()) {
                    case "FAILED", "CANCELLED" -> error;
                    default -> null;
                };
            }
            // Servers through 0.10.0 sent only the English message.
            return error.equals("Job failed") || error.startsWith("Job failed: ") || error.equals("Job cancelled")
                    ? error
                    : null;
        } catch (RuntimeException notJson) {
            return null;
        }
    }

    /**
     * A short reason. The JDK client wraps the cause, often without a message: a refused connection is a
     * bare ConnectException, an unknown host a ConnectException around UnresolvedAddressException.
     */
    private static String reason(Throwable e) {
        String message = null;
        boolean refused = false;
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof HttpTimeoutException) return "timed out";
            if (t instanceof UnresolvedAddressException || t instanceof UnknownHostException) return "unknown host";
            if (message == null && t.getMessage() != null && !t.getMessage().isBlank()) message = t.getMessage();
            refused |= t instanceof ConnectException;
        }
        return message != null
                ? message
                : refused ? "connection refused" : e.getClass().getSimpleName();
    }
}
