@SuppressWarnings("module")
module io.fginc.legio.dataset.client {
    requires transitive io.fginc.legio;

    provides io.fginc.legio.LegioConfig.ServiceEnvironment with
            io.fginc.legio.dataset.api.DatasetOptions;

    exports io.fginc.legio.dataset.api;

    uses io.fginc.legio.spi.Connector;

    exports io.fginc.legio.dataset.client;
    exports io.fginc.legio.dataset.client.protocol to
            io.fginc.legio.dataset,
            io.fginc.legio.workflow;
}
