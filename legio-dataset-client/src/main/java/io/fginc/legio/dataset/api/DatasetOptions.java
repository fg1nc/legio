package io.fginc.legio.dataset.api;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.Option;
import java.nio.file.Path;
import java.util.Map;

/// Dataset execution settings for LegioConfig.Builder.option.
public final class DatasetOptions implements LegioConfig.ServiceEnvironment {
    public DatasetOptions() {}

    public static final Option<Long> SHUFFLE_MEMORY = new Option<>(64L << 20, v -> {
        if (v <= 0) throw new IllegalArgumentException("shuffleMemory must be positive");
    });
    public static final Option<Path> SHUFFLE_DIR = new Option<>(null, v -> {});
    public static final Option<AdaptiveExecution> ADAPTIVE = new Option<>(AdaptiveExecution.DEFAULT, v -> {});

    /// Maximum concurrent speculative copies per dataset round. Zero disables copies. Unset (`null`), it is
    /// the coordinator's [LegioConfig#taskConcurrency()]: enough to copy at once every task that a
    /// stalled member was running.
    public static final Option<Integer> MAX_SPECULATIVE_COPIES = new Option<>(null, v -> {
        if (v < 0) throw new IllegalArgumentException("maxSpeculativeCopies must not be negative");
    });

    @Override
    public void configure(LegioConfig.Builder builder, Map<String, String> env) {
        LegioConfig.Builder.ifSet(
                env, "LEGIO_SHUFFLE_MEMORY", v -> builder.option(SHUFFLE_MEMORY, LegioConfig.Builder.bytesOf(v)));
        LegioConfig.Builder.ifSet(env, "LEGIO_SHUFFLE_DIR", v -> builder.option(SHUFFLE_DIR, Path.of(v)));
        LegioConfig.Builder.ifSet(
                env,
                "LEGIO_DATASET_MAX_SPECULATIVE_COPIES",
                v -> builder.option(MAX_SPECULATIVE_COPIES, Integer.parseInt(v)));
        builder.option(ADAPTIVE, builder.option(ADAPTIVE).withEnvironment(env));
    }
}
