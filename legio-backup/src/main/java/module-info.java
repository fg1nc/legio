module io.fginc.legio.backup {
    requires io.fginc.legio;

    uses io.fginc.legio.engine.MapArchive.Catalog;

    provides io.fginc.legio.engine.MapArchive with
            io.fginc.legio.backup.DirectoryArchive;
}
