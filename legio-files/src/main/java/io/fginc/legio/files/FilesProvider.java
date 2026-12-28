package io.fginc.legio.files;

import io.fginc.legio.engine.BinaryMaps;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.files.api.FileEngine;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceScheduler;
import java.nio.file.FileSystem;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/// One NIO attachment per member with the files service enabled. Storage members only see bytes.
public final class FilesProvider implements EngineHost.Provider, FileEngine {
    private ServiceScheduler scheduler;
    private Clock clock;
    private String cluster;
    private BooleanSupplier running;
    private FileTrees trees;
    private LegioFileSystem fileSystem;

    @Override
    public Capability capability() {
        return LegioFiles.SERVICE;
    }

    @Override
    public EngineHost.Engine bind(EngineHost host, List<EngineHost.Engine> dependencies) {
        scheduler = host.scheduler();
        clock = host.clock();
        return this;
    }

    @Override
    public void configure(
            String cluster,
            BinaryMaps maps,
            Supplier<String> ids,
            Predicate<String> deduplicated,
            BooleanSupplier running) {
        this.cluster = cluster;
        this.running = running;
        trees = new FileTrees(maps, clock, ids, scheduler, deduplicated);
    }

    @Override
    public void start(Clock memberClock, Executor executor) {
        fileSystem = LegioFileSystemProvider.installed().attach(cluster, trees, running);
    }

    @Override
    public FileSystem fileSystem() {
        return fileSystem;
    }

    @Override
    public Tree tree(String name) {
        return trees.tree(name);
    }

    @Override
    public byte[] handle(Request request) {
        throw new IllegalArgumentException("The files service has no remote operations");
    }

    @Override
    public void close() {
        if (fileSystem != null) fileSystem.close();
    }
}
