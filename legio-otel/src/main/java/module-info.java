@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"})
module io.fginc.legio.otel {
    requires transitive io.fginc.legio;
    requires transitive io.opentelemetry.api;

    exports io.fginc.legio.otel;
}
