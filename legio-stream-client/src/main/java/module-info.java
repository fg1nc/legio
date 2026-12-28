@SuppressWarnings("module")
module io.fginc.legio.stream.client {
    requires transitive io.fginc.legio;

    provides io.fginc.legio.LegioConfig.ServiceEnvironment with
            io.fginc.legio.stream.api.StreamOptions;

    exports io.fginc.legio.stream.api;
    exports io.fginc.legio.stream.client;
    exports io.fginc.legio.stream.client.protocol to
            io.fginc.legio.stream;
}
