package io.fginc.legio.operations;

import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.TextEntries;
import java.io.IOException;
import java.util.List;
import java.util.Objects;

public interface StreamingOperations {
    static StreamingOperations on(Legio member) {
        return member.service(StreamingOperations.class)
                .orElseThrow(() -> new LegioException("Service stream unavailable. Enable legio-stream on the member"));
    }

    record Pipeline(
            String name,
            String source,
            int sourceCapacity,
            String destination,
            int destinationCapacity,
            String prefix) {
        public Pipeline {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(destination, "destination");
            Objects.requireNonNull(prefix, "prefix");
            TextEntries.mapName(source);
            TextEntries.mapName(destination);
            if (name.isBlank() || source.equals(destination) || sourceCapacity < 1 || destinationCapacity < 1)
                throw new IllegalArgumentException("Invalid topic pipeline");
        }
    }

    record Stream(String id, String name, String status, String error) {
        public Stream {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(status, "status");
        }
    }

    Stream startStream(Pipeline plan) throws IOException, InterruptedException;

    List<Stream> streams() throws IOException, InterruptedException;

    Stream stream(String id) throws IOException, InterruptedException;

    void cancelStream(String id) throws IOException, InterruptedException;
}
