package io.fginc.legio.server;

import ch.qos.logback.classic.Level;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** One writer, two independent rotations. Only the operator reads the alert history. */
final class LogFiles implements AutoCloseable {
    private final Rotation errors;
    private final Rotation recent;
    private final AtomicLong lost = new AtomicLong();
    private final ThreadPoolExecutor writer = new ThreadPoolExecutor(
            1,
            1,
            0,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(512),
            Thread.ofPlatform().daemon().name("legio-log-files").factory(),
            (task, pool) -> lost.incrementAndGet());

    LogFiles(Path directory, long budget) throws IOException {
        if (budget < 100_000) throw new IllegalArgumentException("LEGIO_LOG_FILE_BYTES must be at least 100000");
        Files.createDirectories(directory);
        errors = new Rotation(directory.resolve("legio-errors.log"), budget / 5 * 2);
        recent = new Rotation(directory.resolve("legio-recent.log"), budget / 10);
    }

    void write(long time, String domain, byte[] text, boolean important) {
        writer.execute(() -> {
            String line = time + " " + domain + " " + new String(text, StandardCharsets.UTF_8) + "\n";
            if (important) append(errors, line);
            append(recent, line);
        });
    }

    private void append(Rotation target, String line) {
        try {
            target.append(line);
        } catch (IOException e) {
            lost.incrementAndGet();
        }
    }

    long lost() {
        return lost.get();
    }

    String history(long before, Level minimum, String domain) throws IOException {
        var lines = new ArrayDeque<String>();
        long since = 0;
        for (Path file : new Path[] {errors.previous(), errors.file}) {
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) continue;
            try (var reader = Files.newBufferedReader(file)) {
                for (String line; (line = reader.readLine()) != null; ) {
                    String[] fields = line.split(" ", 4);
                    if (fields.length != 4) continue;
                    long time;
                    try {
                        time = Long.parseLong(fields[0]);
                    } catch (NumberFormatException ignored) {
                        continue;
                    }
                    if (since == 0) since = time;
                    if (time >= before || (domain != null && !domain.equals(fields[1]))) continue;
                    Level level = Level.toLevel(fields[2], null);
                    if (level == null || !level.isGreaterOrEqual(minimum)) continue;
                    if (lines.size() == 100) lines.removeFirst();
                    lines.addLast(time + " " + fields[2] + " " + fields[3]);
                }
            } catch (java.nio.file.NoSuchFileException ignored) {
                // A rotation raced this best-effort snapshot.
            }
        }
        lines.addFirst("0 0 " + since);
        return String.join("\n", lines);
    }

    @Override
    public void close() {
        writer.shutdown();
        try {
            if (!writer.awaitTermination(5, TimeUnit.SECONDS)) writer.shutdownNow();
        } catch (InterruptedException e) {
            writer.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static final class Rotation {
        final Path file;
        final long limit;

        Rotation(Path file, long limit) throws IOException {
            this.file = file;
            this.limit = limit;
            for (Path path : new Path[] {file.resolveSibling(file.getFileName() + ".1"), file}) {
                if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)
                        && (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > limit))
                    throw new IOException("Invalid or oversized log file: " + path);
            }
        }

        Path previous() {
            return file.resolveSibling(file.getFileName() + ".1");
        }

        void append(String line) throws IOException {
            byte[] data = line.getBytes(StandardCharsets.UTF_8);
            if (Files.exists(file) && Files.size(file) > limit - data.length)
                Files.move(file, previous(), StandardCopyOption.REPLACE_EXISTING);
            Files.write(file, data, StandardOpenOption.CREATE, StandardOpenOption.APPEND, LinkOption.NOFOLLOW_LINKS);
        }
    }
}
