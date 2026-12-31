module io.fginc.legio.workflow {
    requires transitive io.fginc.legio.batch;
    requires transitive io.fginc.legio.dataset.client;
    requires io.fginc.legio.coordination;

    exports io.fginc.legio.workflow;

    uses io.fginc.legio.spi.Connector;

    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.workflow.internal.WorkflowProvider;
}
