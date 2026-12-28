module io.fginc.legio.metrics {
    requires transitive io.fginc.legio;
    requires transitive java.management;

    exports io.fginc.legio.metrics;

    uses io.fginc.legio.metrics.MeasureSource;

    provides io.fginc.legio.JvmInfo.Sampler with
            io.fginc.legio.metrics.internal.JvmSampler;
}
