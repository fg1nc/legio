package io.fginc.legio.operations;

import io.fginc.legio.api.Compute.Receipt;
import io.fginc.legio.api.Legio;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Launches a computation over a range of indices from outside the cluster. Its code and inputs are kept on the
 * servers' disks before the receipt, so the client may leave and the cluster may stop. The servers need fixed
 * voters ({@code LEGIO_CP_VOTERS}) and persistent maps. Follow the batch with {@link io.fginc.legio.api.Compute#job}.
 */
public interface DurableSubmissions {
    static DurableSubmissions on(Legio client) {
        if (client.compute() instanceof DurableSubmissions batches) return batches;
        throw new UnsupportedOperationException(
                "Durable batches are sent over HTTP, or with DurableBatches on a member");
    }

    /**
     * An immutable copy of a map.
     *
     * @param name   name of the copy, which never designates other data
     * @param map    map it was made from, the name under which the computation reads it
     * @param digest SHA-256 of the entries
     */
    record FrozenMap(String name, String map, long entries, String digest) {}

    /**
     * What a batch may have in flight.
     *
     * @param packets     packets sent and not yet written
     * @param bytes       bytes of these packets and of their answers
     * @param packetBytes largest answer to one packet
     */
    record Limits(int packets, long bytes, int packetBytes) {
        public static final Limits DEFAULT = new Limits(4, 4_000_000, 500_000);
    }

    /**
     * One batch.
     *
     * @param id          identifier chosen by the application, up to 200 characters
     * @param className   record implementing {@code io.fginc.legio.batch.DurableBatch.Function}, found in {@code code}
     * @param start       first index
     * @param end         upper bound, excluded
     * @param outputMap   empty persistent map, dedicated to this batch, that receives one result per index
     * @param code        reference given by {@link #freezeCode}
     * @param parameters  text of each component of the record, by name
     * @param sources     names of the copies it reads, made by {@link #freezeMap}
     * @param readers     uuids of the members that may follow it, besides the one that accepts it
     * @param controllers uuids of the members that may also cancel and remove it
     * @param retention   time to keep the result once complete, in whole milliseconds
     */
    record DurableRequest(
            String id,
            String className,
            long start,
            long end,
            String outputMap,
            String code,
            Map<String, String> parameters,
            List<String> sources,
            List<String> readers,
            List<String> controllers,
            Duration retention,
            Limits limits) {
        public DurableRequest {
            for (String text : new String[] {id, className, outputMap, code})
                if (text.isBlank()) throw new IllegalArgumentException("Empty id, class, output map or code");
            if (start < 0 || start >= end) throw new IllegalArgumentException("Expected 0 <= from < to");
            parameters = Map.copyOf(parameters);
            sources = List.copyOf(sources);
            readers = List.copyOf(readers);
            controllers = List.copyOf(controllers);
            Objects.requireNonNull(retention);
            Objects.requireNonNull(limits);
        }

        /** A batch without copies that only the member accepting it can follow. Its result stays 24 hours. */
        public DurableRequest(
                String id,
                String className,
                long start,
                long end,
                String outputMap,
                String code,
                Map<String, String> parameters) {
            this(
                    id,
                    className,
                    start,
                    end,
                    outputMap,
                    code,
                    parameters,
                    List.of(),
                    List.of(),
                    List.of(),
                    Duration.ofDays(1),
                    Limits.DEFAULT);
        }

        /** The same batch on this code. */
        public DurableRequest withCode(String code) {
            return new DurableRequest(
                    id,
                    className,
                    start,
                    end,
                    outputMap,
                    code,
                    parameters,
                    sources,
                    readers,
                    controllers,
                    retention,
                    limits);
        }
    }

    /**
     * Keeps the JAR of an application and those it depends on, 64 MiB in all once expanded. Leave Legio out.
     *
     * @return the SHA-256 of the classes and resources, the same for the same files
     */
    String freezeCode(Path... jars) throws IOException, InterruptedException;

    /**
     * Copies a map under a final name. Stop its writers first: a write during the copy refuses it. Asking again
     * with the same content returns the same copy.
     */
    FrozenMap freezeMap(String map, String name) throws IOException, InterruptedException;

    /**
     * Accepts a batch. The same request gives the same receipt again.
     *
     * @throws io.fginc.legio.api.UnknownOutcomeException if the batch may have been accepted: send the same request again
     */
    Receipt submitDurable(DurableRequest request) throws IOException, InterruptedException;
}
