package io.fginc.legio.files.api;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

final class LocalFiles implements io.fginc.legio.operations.FileAccess {
    final FileEngine engine;
    private final ConcurrentHashMap<String, LegioFiles> trees = new ConcurrentHashMap<>();

    LocalFiles(FileEngine engine) {
        this.engine = engine;
    }

    @Override
    public LegioFiles files(String name) {
        return trees.computeIfAbsent(
                Objects.requireNonNull(name, "name"), n -> new LegioFiles(engine.tree(n), engine.fileSystem()));
    }

    @Override
    public List<String> fileTrees() throws IOException {
        try (var stream = java.nio.file.Files.list(engine.fileSystem().getPath("/"))) {
            return stream.map(p -> p.getFileName().toString()).sorted().toList();
        }
    }
}
