package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.files.api.LegioFiles;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Files that queries name by URL, copied into the cluster so that every member can read them. A copy is used again
 * as long as the server says that the file has not changed, and deleted with the page. No message or log shows
 * more of a URL than its host: the rest may hold a signature.
 */
final class SqlDownloads implements AutoCloseable {

    /** The file tree of the copies, one directory per console. */
    static final String TREE = "sql-studio";

    static final long MAX_BYTES = 512L << 20;
    private static final Duration TIMEOUT = Duration.ofMinutes(5);

    private final LegioNode legio;
    private final long maxBytes;
    private final String directory = UUID.randomUUID().toString();
    private final Map<URI, Copy> copies = new HashMap<>();

    /** @param tag, modified what the server said of the file, or null */
    private record Copy(String file, String tag, String modified) {}

    SqlDownloads(LegioNode legio, long maxBytes) {
        this.legio = legio;
        this.maxBytes = maxBytes;
    }

    static boolean isUrl(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return lower.startsWith("http://") || lower.startsWith("https://");
    }

    /**
     * Copies the file at {@code url} unless its copy is up to date.
     *
     * @return the copy: the tree, then the file in it
     * @throws IllegalArgumentException when it cannot be downloaded, with a message for the user
     */
    synchronized String fetch(String url) {
        URI uri;
        try {
            uri = new URI(url);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Not a valid URL: " + e.getReason());
        }
        if (uri.getHost() == null) throw new IllegalArgumentException("Not a valid URL: no host");
        Copy copy = copies.get(uri);
        HttpRequest.Builder request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(30));
        if (copy != null && copy.tag() != null) request.header("If-None-Match", copy.tag());
        else if (copy != null && copy.modified() != null) request.header("If-Modified-Since", copy.modified());
        // Not close(): it would wait for a transfer given up.
        HttpClient http = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        CompletableFuture<Void> deadline =
                new CompletableFuture<Void>().completeOnTimeout(null, TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        deadline.thenRun(http::shutdownNow);
        try {
            HttpResponse<InputStream> response = http.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
            try (InputStream body = response.body()) {
                if (response.statusCode() == 304 && copy != null) return TREE + "/" + copy.file();
                if (response.statusCode() != 200) {
                    throw new IllegalArgumentException(uri.getHost() + " answered " + response.statusCode());
                }
                String file = copy != null ? copy.file() : directory + "/" + copies.size() + ".parquet";
                LegioFiles.on(legio, TREE).upload(file, new Limited(body, maxBytes));
                copies.put(
                        uri,
                        new Copy(
                                file,
                                response.headers().firstValue("ETag").orElse(null),
                                response.headers().firstValue("Last-Modified").orElse(null)));
                return TREE + "/" + file;
            }
        } catch (IOException e) {
            String reason = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            throw new IllegalArgumentException("Cannot download from " + uri.getHost() + ": " + reason, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalArgumentException("Download from " + uri.getHost() + " interrupted", e);
        } finally {
            deadline.cancel(false);
            http.shutdownNow();
        }
    }

    /** Deletes the copies, as far as the cluster still answers. */
    @Override
    public synchronized void close() {
        try {
            for (Copy copy : copies.values()) LegioFiles.on(legio, TREE).deleteIfExists(copy.file());
            if (!copies.isEmpty()) LegioFiles.on(legio, TREE).deleteIfExists(directory);
        } catch (IOException | RuntimeException e) {
            System.getLogger(SqlDownloads.class.getName())
                    .log(System.Logger.Level.WARNING, "Downloaded files left in legio:/" + TREE + "/" + directory, e);
        }
        copies.clear();
    }

    /** Fails past {@code left} bytes, so that nothing is written. */
    private static final class Limited extends FilterInputStream {
        private final long max;
        private long left;

        Limited(InputStream in, long max) {
            super(in);
            this.max = max;
            this.left = max;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) count(1);
            return b;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int n = super.read(buffer, offset, length);
            if (n > 0) count(n);
            return n;
        }

        private void count(int n) throws IOException {
            left -= n;
            if (left < 0) throw new IOException("the file is larger than " + (max >> 20) + " MiB");
        }
    }
}
