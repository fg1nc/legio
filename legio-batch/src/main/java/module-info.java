@SuppressWarnings("module")
module io.fginc.legio.batch {
    requires transitive io.fginc.legio;
    requires transitive io.fginc.legio.operations;
    requires io.fginc.legio.compute;
    requires io.fginc.legio.coordination;
    requires static io.fginc.legio.metrics;

    exports io.fginc.legio.batch;
    exports io.fginc.legio.batch.protocol to
            io.fginc.legio.workflow;

    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.batch.internal.BatchProvider;
    provides io.fginc.legio.metrics.MeasureSource with
            io.fginc.legio.batch.internal.BatchMeasures;
    provides io.fginc.legio.spi.DeploymentTrust with
            io.fginc.legio.batch.internal.BatchProvider;
}
