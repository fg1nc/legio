module io.fginc.legio.backup {
    requires io.fginc.legio;

    provides io.fginc.legio.engine.MapArchive with
            io.fginc.legio.backup.DirectoryArchive;
}
