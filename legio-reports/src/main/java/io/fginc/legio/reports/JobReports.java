package io.fginc.legio.reports;

import io.fginc.legio.LegioNode;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;

/** Deployment and execution of trusted, class-only applications on data members. */
public final class JobReports {
    private JobReports() {}

    public static String deploy(LegioNode node, String id, InputStream input, boolean json) throws IOException {
        return io.fginc.legio.operations.ServiceLines.deployment(
                id, node.applications().deployArchive(id, input), json);
    }

    public static String run(LegioNode node, String action, List<String> args, boolean json) {
        try {
            return io.fginc.legio.operations.ComputeLines.jobs(node.compute(), action, args, json);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Job operation interrupted", stopped);
        } catch (IOException failure) {
            throw new IllegalStateException("Job operation failed", failure);
        }
    }
}
