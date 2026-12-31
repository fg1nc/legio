module io.fginc.legio.collections {
    requires transitive io.fginc.legio;

    exports io.fginc.legio.collections.api;

    opens io.fginc.legio.collections.api to
            io.fginc.legio;

    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.collections.LiveTopics;
    provides io.fginc.legio.MemberStructures with
            io.fginc.legio.collections.Structures;
    provides io.fginc.legio.spi.EntryCommand.Provider with
            io.fginc.legio.collections.BufferCommands;
}
