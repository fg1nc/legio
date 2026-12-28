/// Shared file trees, block manifests and the legio: NIO provider.
module io.fginc.legio.files {
    requires transitive io.fginc.legio.operations;
    requires transitive io.fginc.legio;

    exports io.fginc.legio.files.api;

    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.files.FilesProvider;
    provides java.nio.file.spi.FileSystemProvider with
            io.fginc.legio.files.LegioFileSystemProvider;
}
