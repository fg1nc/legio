package io.fginc.legio.batch;

import java.io.Serializable;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;

/// A computation over a range of indices whose code and inputs are frozen before it is accepted.
/// Submit it with [DurableBatches#submit].
///
/// @param <T> result type supported by the member serializer; prefer JDK types, readable without the frozen
/// code
/// @param fromInclusive first index
/// @param toExclusive upper bound, excluded
/// @param function computation and its parameters, copied at submission; its classes run from `code`
/// @param code JARs holding the function and its dependencies
/// @param sources maps the function reads, at most one snapshot per map
/// @param credits outstanding packet and byte limits
/// @param outputMap persistent map receiving one [Batch.Result] per index, empty and dedicated to this batch
/// @param readers uuids of the members allowed to follow the job and read its result
/// @param controllers uuids of the members allowed to cancel and remove it, and to read it
/// @param resultRetention time to keep the result after publication, as in [io.fginc.legio.JobDefinition]
public record DurableBatch<T>(
        long fromInclusive,
        long toExclusive,
        Function<T> function,
        FrozenCode code,
        List<Snapshot> sources,
        Batch.Credits credits,
        String outputMap,
        Set<String> readers,
        Set<String> controllers,
        Duration resultRetention) {

    /// A computation on frozen inputs. Its captures are its parameters. Give the same result for the same
    /// index and sources, and derive random seeds from the index.
    @FunctionalInterface
    public interface Function<T> extends Serializable {
        /// Returns the value for this index, possibly null.
        T apply(long index, Sources sources) throws Exception;
    }

    /// The snapshots of the batch.
    public interface Sources {
        /// Opens the copy of the map frozen under this name.
        /// @throws FrozenInputError if the batch froze no such map
        <K, V> Source<K, V> map(String map);
    }

    /// Read-only entries of a snapshot. Each read goes to the member holding the entry: keep what many
    /// indices share in a field marked `transient` rather than reading it again.
    /// Every method throws [FrozenInputError] when the copy cannot be read.
    public interface Source<K, V> {
        /// Returns the value, or null when the map had no such key.
        V get(K key);

        /// Number of entries.
        long size();

        /// Visits every entry, in no particular order.
        void forEach(BiConsumer<? super K, ? super V> visitor);
    }

    /// Checks the range, the output map and the sources.
    public DurableBatch {
        if (fromInclusive < 0 || fromInclusive >= toExclusive) {
            throw new IllegalArgumentException("Expected 0 <= fromInclusive < toExclusive");
        }
        Objects.requireNonNull(function, "function");
        Objects.requireNonNull(code, "code");
        Objects.requireNonNull(credits, "credits");
        Objects.requireNonNull(outputMap, "outputMap");
        sources = List.copyOf(sources);
        var maps = new HashSet<String>();
        for (var source : sources) {
            if (!maps.add(source.map())) throw new IllegalArgumentException("Two snapshots of " + source.map());
        }
        readers = Set.copyOf(readers);
        controllers = Set.copyOf(controllers);
    }

    /// A batch without sources that only its submitter can follow. Its result stays 24 hours.
    public DurableBatch(
            long fromInclusive,
            long toExclusive,
            Function<T> function,
            FrozenCode code,
            Batch.Credits credits,
            String outputMap) {
        this(
                fromInclusive,
                toExclusive,
                function,
                code,
                List.of(),
                credits,
                outputMap,
                Set.of(),
                Set.of(),
                Duration.ofDays(1));
    }

    /// The same batch reading these snapshots.
    public DurableBatch<T> reading(Snapshot... snapshots) {
        return with(List.of(snapshots), readers, controllers, resultRetention);
    }

    /// The same batch, readable by these members.
    public DurableBatch<T> readableBy(String... members) {
        return with(sources, Set.of(members), controllers, resultRetention);
    }

    /// The same batch, controlled by these members.
    public DurableBatch<T> controlledBy(String... members) {
        return with(sources, readers, Set.of(members), resultRetention);
    }

    /// The same batch, whose result stays readable this long after publication.
    public DurableBatch<T> retainResultFor(Duration duration) {
        return with(sources, readers, controllers, duration);
    }

    private DurableBatch<T> with(
            List<Snapshot> sources, Set<String> readers, Set<String> controllers, Duration resultRetention) {
        return new DurableBatch<>(
                fromInclusive,
                toExclusive,
                function,
                code,
                sources,
                credits,
                outputMap,
                readers,
                controllers,
                resultRetention);
    }
}
