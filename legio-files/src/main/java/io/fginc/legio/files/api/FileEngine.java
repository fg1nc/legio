package io.fginc.legio.files.api;

import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.engine.BinaryMaps;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.FileSystem;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/// Optional local file engine. Only members serving file requests bind this contract.
public interface FileEngine extends MemberContext.Attachment {
    @Override
    default List<?> attach(LegioNode member) {
        MemberContext context = MemberContext.of(member);
        configure(
                context.clusterName(),
                context.binaryMaps(LegioFiles.SERVICE),
                member::nextId,
                name -> context.storagePolicy(name).deduplicated(),
                context::isRunning);
        return List.of(new LocalFiles(this));
    }

    void configure(
            String cluster,
            BinaryMaps maps,
            Supplier<String> ids,
            Predicate<String> deduplicated,
            BooleanSupplier running);

    FileSystem fileSystem();

    Tree tree(String name);

    /// Operations used by the member facade. The implementation and NIO share the same tree.
    interface Tree {
        String name();

        String normalized(String path);

        BasicFileAttributes attributes(String path) throws IOException;

        boolean exists(String path) throws IOException;

        SeekableByteChannel openRead(String path) throws IOException;

        WritableByteChannel openWrite(String path, boolean createNew, boolean create) throws IOException;

        long write(String path, InputStream content, boolean createNew) throws IOException;

        boolean delete(String path) throws IOException;

        void move(String source, String target, boolean replace) throws IOException;

        List<String> list(String directory) throws IOException;

        void createDirectory(String path) throws IOException;

        void createDirectories(String path) throws IOException;

        int sweep() throws IOException;

        int sweep(Duration staleAfter) throws IOException;

        FileTreeStats stats() throws IOException;
    }
}
