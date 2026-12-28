module io.fginc.legio.dataset {
    requires io.fginc.legio.operations;
    requires transitive io.fginc.legio.dataset.client;
    requires transitive io.fginc.legio.compute;
    requires io.fginc.legio.coordination;

    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.dataset.DatasetProvider;
}
