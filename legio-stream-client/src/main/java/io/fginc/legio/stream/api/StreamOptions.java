package io.fginc.legio.stream.api;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioConfig.Option;
import java.time.Duration;
import java.util.Map;

/// Streaming checkpoint settings for LegioConfig.Builder.option.
public final class StreamOptions implements LegioConfig.ServiceEnvironment {
    public StreamOptions() {}

    public static final Option<Duration> CHECKPOINT_INTERVAL = new Option<>(Duration.ZERO, v -> {
        if (v.isNegative()) throw new IllegalArgumentException("streamCheckpointInterval must not be negative");
    });
    public static final Option<Duration> CHECKPOINT_TIMEOUT = new Option<>(Duration.ofMinutes(1), v -> {
        if (!v.isPositive()) throw new IllegalArgumentException("streamCheckpointTimeout must be positive");
    });

    @Override
    public void configure(LegioConfig.Builder builder, Map<String, String> env) {
        LegioConfig.Builder.ifSet(
                env,
                "LEGIO_STREAM_CHECKPOINT_INTERVAL_MS",
                v -> builder.option(CHECKPOINT_INTERVAL, Duration.ofMillis(Long.parseLong(v))));
        LegioConfig.Builder.ifSet(
                env,
                "LEGIO_STREAM_CHECKPOINT_TIMEOUT_MS",
                v -> builder.option(CHECKPOINT_TIMEOUT, Duration.ofMillis(Long.parseLong(v))));
    }
}
