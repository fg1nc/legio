package io.fginc.legio.operations;

import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

public interface FileAccess {
    static FileAccess on(Legio member) {
        return member.service(FileAccess.class)
                .orElseThrow(() -> new LegioException("Service files unavailable. Enable legio-files on the member"));
    }

    Files files(String tree);

    List<String> fileTrees() throws IOException, InterruptedException;

    record FileInfo(boolean directory, long size, Instant modified) {}

    record Item(String name, FileInfo info) {}

    record Preview(String text, boolean truncated) {}

    interface Files {
        List<Item> directory(String path) throws IOException, InterruptedException;

        List<String> list(String path) throws IOException, InterruptedException;

        FileInfo stat(String path) throws IOException, InterruptedException;
        /** At most the first 64 KiB interpreted as UTF-8. */
        Preview preview(String path) throws IOException, InterruptedException;

        void createDirectories(String path) throws IOException, InterruptedException;

        void move(String path, String target) throws IOException, InterruptedException;

        void delete(String path) throws IOException, InterruptedException;

        long upload(String path, Path local) throws IOException, InterruptedException;

        long download(String path, Path local) throws IOException, InterruptedException;
    }
}
