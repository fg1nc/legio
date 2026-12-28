package io.fginc.legio.dataset.files;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Files of a dataset in a directory: where a location points, which files a source reads, and how
 * a sink commits one file per partition, once.
 *
 * <p>A write has an id. Its task for partition {@code p} writes a hidden temporary file, then renames
 * it to the partition's hidden file of that write, {@code .part-0000p<extension>.<writeId>}, only if
 * that name is free: a second attempt at the same partition finds it taken and drops its own file.
 * Once every partition is written, the commit renames each to {@code part-0000p<extension>}. A late
 * task of another write, cancelled or replaced, only ever makes hidden files under its own write's
 * id: it never takes a partition of this write, and it never shows a file. Names starting with
 * {@code .} or {@code _} are not data.
 */
public final class PartFiles {

    private static final String SUCCESS = "_SUCCESS";

    private PartFiles() {}

    /** {@code location} as a path: a URI with a scheme ({@code legio:}, {@code file:}), else a local path. */
    public static Path path(String location) {
        if (location.matches("[a-zA-Z][a-zA-Z0-9+.-]+:.*")) {
            return Path.of(URI.create(location));
        }
        return Path.of(location);
    }

    /**
     * The data files of {@code location}: itself when a file, else its visible regular files ending
     * with {@code extension}, by name. A symbolic link in the directory is not followed.
     */
    public static List<Path> files(Path location, String extension) throws IOException {
        if (!Files.isDirectory(location)) {
            if (!Files.exists(location)) {
                throw new IOException("No such file or directory: " + location);
            }
            return List.of(location);
        }
        try (Stream<Path> listed = Files.list(location)) {
            return listed.filter(p -> visible(p) && p.getFileName().toString().endsWith(extension))
                    .filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
                    .sorted()
                    .toList();
        }
    }

    /** The name of partition {@code partition}'s file. */
    private static String name(int partition, String extension) {
        return String.format("part-%05d%s", partition, extension);
    }

    /**
     * Creates {@code directory} if needed, and makes sure it holds no part file of an earlier write:
     * deleted when {@code overwrite}, refused otherwise.
     */
    public static void prepare(Path directory, String extension, boolean overwrite) throws IOException {
        Files.createDirectories(directory);
        List<Path> earlier;
        try (Stream<Path> listed = Files.list(directory)) {
            earlier = listed.filter(p -> {
                        String name = p.getFileName().toString();
                        return (name.startsWith("part-") && name.endsWith(extension)) || name.equals(SUCCESS);
                    })
                    .toList();
        }
        if (earlier.isEmpty()) {
            return;
        }
        if (!overwrite) {
            throw new IllegalStateException(directory + " already holds " + earlier.size()
                    + " files of an earlier write: choose another directory, or overwrite");
        }
        for (Path p : earlier) {
            Files.deleteIfExists(p);
        }
    }

    /** The hidden file of {@code partition} of write {@code writeId}, until the commit shows it. */
    public static Path written(Path directory, String writeId, int partition, String extension) {
        return directory.resolve("." + name(partition, extension) + "." + checked(writeId));
    }

    /** A new hidden file in {@code directory} for an attempt at {@code partition} of write {@code writeId}. */
    public static Path temporary(Path directory, String writeId, int partition, String extension) {
        return directory.resolve(
                "." + name(partition, extension) + "." + checked(writeId) + "." + UUID.randomUUID() + ".tmp");
    }

    /**
     * Renames {@code temporary} to {@code target} if no attempt did it first.
     *
     * @return {@code false} when {@code target} was already there: {@code temporary} is then deleted
     */
    public static boolean commit(Path temporary, Path target) throws IOException {
        try {
            Files.move(temporary, target);
            return true;
        } catch (FileAlreadyExistsException e) {
            Files.deleteIfExists(temporary);
            return false;
        }
    }

    /**
     * Shows the {@code partitions} files of write {@code writeId} under their names, deletes the hidden
     * files left by failed attempts and other writes, and marks the write done.
     *
     * @throws IOException when a partition of the write has no file, or its name is taken
     */
    public static void finish(Path directory, String writeId, int partitions, String extension) throws IOException {
        for (int p = 0; p < partitions; p++) {
            Path written = written(directory, writeId, p, extension);
            if (!Files.exists(written, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("Partition " + p + " of write " + writeId + " has no file in " + directory);
            }
        }
        for (int p = 0; p < partitions; p++) {
            Files.move(written(directory, writeId, p, extension), directory.resolve(name(p, extension)));
        }
        try (Stream<Path> listed = Files.list(directory)) {
            listed.filter(p -> p.getFileName().toString().startsWith(".part-")).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        Files.write(directory.resolve(SUCCESS), new byte[0]);
    }

    /** {@code writeId}, when it can be part of a file name. */
    private static String checked(String writeId) {
        if (!writeId.matches("[A-Za-z0-9_-]{1,128}")) {
            throw new IllegalArgumentException("A write id of letters, digits, - and _: " + writeId);
        }
        return writeId;
    }

    private static boolean visible(Path p) {
        String name = p.getFileName().toString();
        return !name.startsWith(".") && !name.startsWith("_");
    }
}
