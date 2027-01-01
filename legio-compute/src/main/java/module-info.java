@SuppressWarnings("module")
module io.fginc.legio.compute {
    requires io.fginc.legio.query;
    requires transitive io.fginc.legio;
    requires transitive io.fginc.legio.operations;
    requires java.management;
    requires static jdk.management;
    requires static io.fginc.legio.metrics;

    exports io.fginc.legio.compute.api;
    exports io.fginc.legio.compute.protocol to
            io.fginc.legio.batch,
            io.fginc.legio.dataset,
            io.fginc.legio.stream,
            io.fginc.legio.server,
            io.fginc.legio.reports;

    // The member's structural serializer reads the private job and deployment records.
    opens io.fginc.legio.compute to
            io.fginc.legio;

    provides io.fginc.legio.LegioConfig.ServiceEnvironment with
            io.fginc.legio.compute.api.ComputeOptions;
    provides io.fginc.legio.metrics.MeasureSource with
            io.fginc.legio.compute.JobMeasures;
    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.compute.PayerCapability;
    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.compute.ComputeProvider;
    provides io.fginc.legio.MemberContext.Operations with
            io.fginc.legio.compute.JavaOperations;
    provides io.fginc.legio.spi.DeploymentTrust with
            io.fginc.legio.compute.JavaOperations;
}
