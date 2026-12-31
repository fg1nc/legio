package io.fginc.legio.stream.api;

import io.fginc.legio.TaskContext;
import java.io.Serializable;
import java.util.Objects;

/// Migrate and validate each event once, before any keyed operation. Newer versions and explicit
/// [Rejected] failures are sent to a bounded dead-letter topic. Other failures fail the subtask.
///
/// @param version current schema version, starting at one
/// @param migration pure validation and transformation for supported versions
/// @param <I> input payload
/// @param <O> normalized payload
public record EventSchema<I, O>(int version, Migration<I, O> migration) implements Serializable {

    /// Validates the schema configuration.
    public EventSchema {
        if (version < 1) throw new IllegalArgumentException("Expected a positive schema version");
        Objects.requireNonNull(migration);
    }

    /// The original identifier and event time are preserved across migration and replay.
    /// @param id stable application identity for deduplication
    /// @param version input schema version
    /// @param time event time in epoch milliseconds
    /// @param payload data validated by the migration
    /// @param <T> payload type
    public record Event<T>(String id, int version, long time, T payload) implements Serializable {
        /// Checks the envelope, leaving payload validation to the application.
        public Event {
            if (id.isBlank() || version < 1) throw new IllegalArgumentException("Invalid event identity or version");
        }
    }

    /// Validation and migration of current or older data. Never retain a member or a client here.
    /// @param <I> received payload
    /// @param <O> normalized payload
    @FunctionalInterface
    public interface Migration<I, O> extends Serializable {
        /// @param event input including its version
        /// @return normalized non-null payload
        /// @throws Rejected if this particular payload is invalid or its version is unsupported
        O migrate(Event<I> event) throws Rejected;
    }

    /// Explicit validation failure. The reason is persisted alongside the original event.
    public static final class Rejected extends Exception {
        /// @param reason non-sensitive diagnostic code
        public Rejected(String reason) {
            super(reason);
            if (reason.isBlank()) throw new IllegalArgumentException("Missing rejection reason");
        }
    }

    /// Normalizes valid events. Each rejected input is published before its position can be
    /// checkpointed. Publication failures propagate. Reprocessing may produce duplicates.
    /// @param input stream of versioned events
    /// @param errors bounded destination for rejected inputs
    /// @return only the successfully normalized events
    public DataStream<Event<O>> apply(DataStream<Event<I>> input, DeadLetters<I> errors) {
        return input.map(this::convert)
                .to(new RejectSink<>(Objects.requireNonNull(errors)))
                .filter(result -> result.failure() == null)
                .map(Result::value);
    }

    private Result<I, O> convert(Event<I> event) {
        try {
            if (event.version() > version) throw new Rejected("UNSUPPORTED_VERSION");
            O value = Objects.requireNonNull(migration.migrate(event), "Missing normalized payload");
            return new Result<>(new Event<>(event.id(), version, event.time(), value), null);
        } catch (Rejected invalid) {
            return new Result<>(null, new DeadLetters.Failure<>(event, version, invalid.getMessage()));
        }
    }

    private record Result<I, O>(Event<O> value, DeadLetters.Failure<I> failure) {}

    private record RejectSink<I, O>(DeadLetters<I> errors) implements StreamSink<Result<I, O>> {
        @Override
        public boolean supportsSavepointReplay() {
            return true;
        }

        @Override
        public Writer<Result<I, O>> open(int subtask, int parallelism, TaskContext task) {
            var log = errors.log(task.legio());
            return new Writer<>() {
                @Override
                public void write(Result<I, O> result) {
                    if (result.failure() != null) log.publish(result.failure());
                }

                @Override
                public byte[] prepare(long checkpoint) {
                    return new byte[0];
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {}
            };
        }

        @Override
        public String describe() {
            return "dead letters '" + errors.topic() + "'";
        }
    }
}
