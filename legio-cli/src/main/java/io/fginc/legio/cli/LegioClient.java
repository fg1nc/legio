package io.fginc.legio.cli;

import java.io.IOException;
import java.util.List;

/** Operations available to commands, whether run on a member or through the HTTP API. */
public interface LegioClient {

    /// Sends an operator request only to an explicitly trusted server origin. A member can
    /// freely publish a URL, so never forward the console's credential to that URL by default.
    ///
    /// @param env operator environment with trusted server URLs and token settings
    /// @param advertised base URL published by the selected member
    /// @param key expected member identity, including generation for mutations
    /// @param action preview, start, resume, stop or restart, null for status
    /// @param heap Java heap for a restart, null to leave it unchanged
    /// @param json whether to request JSON
    /// @return the operator response
    /// @throws IOException if the server is untrusted or unreachable
    /// @throws InterruptedException if interrupted during the request
    static String maintenance(
            java.util.Map<String, String> env, String advertised, String key, String action, String heap, boolean json)
            throws IOException, InterruptedException {
        if (action != null
                && !List.of("preview", "start", "resume", "stop", "restart").contains(action))
            throw new IOException("Unknown maintenance action");
        var url = trustedServer(env, advertised);
        String token = operatorToken(env);
        try (var client = new HttpBackend(url, token)) {
            var format = json
                    ? io.fginc.legio.operations.OperatorReports.Format.JSON
                    : io.fginc.legio.operations.OperatorReports.Format.TEXT;
            if (heap != null) return client.reports().restart(key, heap, format);
            return client.reports()
                    .maintenance(
                            key,
                            action == null
                                    ? io.fginc.legio.operations.OperatorReports.MaintenanceAction.STATUS
                                    : io.fginc.legio.operations.OperatorReports.MaintenanceAction.valueOf(
                                            action.toUpperCase(java.util.Locale.ROOT)),
                            format);
        }
    }

    /// Returns only an explicitly trusted operator origin.
    /// @param env console configuration
    /// @param advertised member URL
    /// @return the matching trusted URL
    /// @throws IOException for an untrusted destination
    static java.net.URI trustedServer(java.util.Map<String, String> env, String advertised) throws IOException {
        var url = HttpBackend.trusted(env, advertised);
        if (url == null) throw new IOException("Add the trusted server URL to LEGIO_MAINTENANCE_SERVERS");
        return url;
    }

    /// Reads the console operator credential.
    /// @param env console configuration
    /// @return the configured token
    /// @throws IOException for missing or unreadable credentials
    static String operatorToken(java.util.Map<String, String> env) throws IOException {
        String token;
        try {
            token = CommandLineParser.token(null, null, env);
        } catch (UsageException e) {
            throw new IOException("Cannot read operator token file", e);
        }
        if (token == null) throw new IOException("Set LEGIO_TOKEN_FILE to the operator token file");
        return token;
    }

    /** Consistency is scoped to one single-key operation. Null keeps the cluster default. */
    record Target(String name, boolean replicated, String consistency) {
        io.fginc.legio.api.LegioMap<String, String> partitioned(io.fginc.legio.api.Legio client) {
            if (replicated) throw new IllegalArgumentException("Expected a partitioned map");
            return client.map(name, consistency == null ? null : io.fginc.legio.api.Consistency.valueOf(consistency));
        }

        io.fginc.legio.api.LegioEntries<String, String> view(io.fginc.legio.api.Legio client) {
            return replicated ? client.replicatedMap(name) : partitioned(client);
        }
    }

    /** Execute a temporary logging request against the visible members. */
    default String logs(LogCommand command) throws IOException, InterruptedException {
        throw new IOException("Logging unsupported");
    }

    io.fginc.legio.api.Legio services();

    io.fginc.legio.operations.OperatorReports reports();

    /// {@return the workflows described in files}
    default io.fginc.legio.operations.WorkflowFiles workflows() {
        throw new UnsupportedOperationException("Workflow files are sent over HTTP: use legio --server");
    }

    /** Remote calls are already audited at the server. */
    default void audit(String action, boolean accepted) {}

    /** A diagnostic for a failed operation, including the exit status for scripts. */
    record Failure(ExitCode code, String message) {}

    /// Maps an I/O failure to a diagnostic and command exit code. The default treats it as a server error.
    ///
    /// @param error failure reported by the client
    /// @return the diagnostic and associated exit status
    default Failure describe(IOException error) {
        return new Failure(ExitCode.SERVER, error.getMessage());
    }
}
