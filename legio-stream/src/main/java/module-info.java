module io.fginc.legio.stream {
    requires io.fginc.legio.operations;
    requires transitive io.fginc.legio.stream.client;
    requires transitive io.fginc.legio;
    requires io.fginc.legio.compute;
    requires io.fginc.legio.coordination;

    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.stream.StreamProvider;
}
