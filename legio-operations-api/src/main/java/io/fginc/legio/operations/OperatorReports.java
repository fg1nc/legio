package io.fginc.legio.operations;

import java.io.IOException;

/**
 * Full operator documents used by the terminal and diagnostics. Unlike the portable observation
 * snapshots these preserve server details such as journal timings, stage diagnostics and Prometheus
 * samples. Only maintenance can change the state of a supervised process.
 */
public interface OperatorReports {
    enum Format {
        TEXT,
        JSON
    }

    enum View {
        MEMBERS,
        PARTITIONS,
        MIGRATIONS,
        QUORUM,
        METRICS,
        STATE
    }

    enum MaintenanceAction {
        STATUS,
        PREVIEW,
        START,
        RESUME,
        STOP,
        RESTART;

        public void validateTarget(String target) {
            if (this != STATUS && (target == null || !target.matches("[^@]+@[0-9]{1,19}")))
                throw new IllegalArgumentException("Expected uuid@generation");
        }
    }

    String info(Format format) throws IOException, InterruptedException;

    String cluster(View view, Format format) throws IOException, InterruptedException;

    String attribute(String key, Format format) throws IOException, InterruptedException;

    String persistence(Format format) throws IOException, InterruptedException;

    /** A mutation requires a target of the form uuid@generation. */
    String maintenance(String target, MaintenanceAction action, Format format) throws IOException, InterruptedException;

    /**
     * Restarts a supervised server that is ready to stop, with another Java heap. The server refuses a
     * size it could not run with, and takes its previous one back when it does not start with this one.
     *
     * @param target server and generation, of the form uuid@generation
     * @param heap   maximum heap, such as {@code 512m} or {@code 8g}
     * @throws UnsupportedOperationException if this provider cannot change the heap on restart
     */
    default String restart(String target, String heap, Format format) throws IOException, InterruptedException {
        throw new UnsupportedOperationException("Restart with a different heap is unavailable");
    }

    /** A null id lists jobs. A single poll returns both the document and its running state. */
    Progress datasets(String id, Format format) throws IOException, InterruptedException;

    record Progress(String body, boolean running) {}

    String outcome(String id, Format format) throws IOException, InterruptedException;
}
