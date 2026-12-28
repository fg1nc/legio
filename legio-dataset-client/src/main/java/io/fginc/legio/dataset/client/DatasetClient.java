package io.fginc.legio.dataset.client;

import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.spi.ServiceDirectory;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/// Submits Dataset actions through a member without activating a local worker.
/// An ordinary submission is sent once. A lost reply does not imply cancellation.
public final class DatasetClient {
    private final ServiceDirectory directory;

    public DatasetClient(ServiceDirectory directory) {
        this.directory = directory;
    }

    /// Builds lazy Dataset plans locally and sends them to an advertised coordinator.
    /// Install application classes and required connectors on the relevant workers.
    public static Datasets connect(LegioNode member) {
        return Datasets.connect(member, new RemoteDataset(member));
    }

    /// Counts a stable map. Concurrent writes do not form a snapshot.
    public CompletableFuture<Long> count(String map) {
        var targets = directory.targets(Datasets.SERVICE);
        if (targets.isEmpty())
            return CompletableFuture.failedFuture(new LegioException("No Dataset executor available"));
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeUTF(map);
        } catch (IOException e) {
            return CompletableFuture.failedFuture(e);
        }
        return directory
                .request(targets.getFirst(), "count", bytes.toByteArray())
                .thenApply(reply -> {
                    if (reply.length != Long.BYTES) throw new LegioException("Invalid count response");
                    return ByteBuffer.wrap(reply).getLong();
                });
    }
}
