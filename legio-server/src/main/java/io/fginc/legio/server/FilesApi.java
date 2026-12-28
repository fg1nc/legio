package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.files.api.FileTreeStats;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.reports.FileDownload;
import io.fginc.legio.reports.FileReports;
import io.fginc.legio.reports.Json;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Read-only JSON view of the file trees ({@link LegioFiles#on}), for the web console and for
 * tools.
 *
 * <ul>
 *   <li>{@code GET /api/files}: {@code {"trees":["docs","media"]}}, the trees written to by any member</li>
 *   <li>{@code GET /api/files/{tree}?path=reports/2026}: the directory's content, directories first:
 *       {@code {"tree":"docs","path":"reports/2026","entries":[{"name":"q4.pdf","path":"reports/2026/q4.pdf",
 *       "directory":false,"size":18342,"modified":"2026-12-20T10:15:30Z"}]}}; {@code path} defaults to the root</li>
 *   <li>{@code GET /api/files/{tree}/stats}: how the tree's blocks are stored over the cluster
 *       ({@link LegioFiles#stats()}): {@code {"tree":"docs","stats":{"fileBlocks":9,"storedBlocks":4,
 *       "sharedBlocks":3,"pendingGenerations":0,"deduplicationRatio":2.25}}}; reads every block
 *       reference of the tree, so the console asks for it when the tree is opened or refreshed</li>
 *   <li>{@code GET /api/files/{tree}/download?path=reports/2026/q4.pdf}: the file's bytes, streamed
 *       block by block with its Content-Length, as an attachment</li>
 * </ul>
 *
 * A missing path is a 404; a tree encrypted with keys this node does not hold fails with a 500, and
 * the server log says why: a 500 never carries the exception's message.
 */
final class FilesApi {

    private static final Logger log = LoggerFactory.getLogger(FilesApi.class);

    private static final String PREFIX = "/api/files";

    private final LegioNode legio;

    FilesApi(LegioNode legio) {
        this.legio = legio;
    }

    void handle(HttpExchange ex) throws IOException {
        if (!Http.readOnly(ex)) {
            return;
        }
        try {
            String rest = ex.getRequestURI().getRawPath().substring(PREFIX.length());
            if (rest.isEmpty() || rest.equals("/")) {
                Http.sendJson(ex, 200, trees());
                return;
            }
            String[] parts = rest.substring(1).split("/", -1);
            String tree = Http.decode(parts[0]);
            String path = FileReports.normalize(Http.queryParameter(ex, "path"));
            if (tree.isEmpty() || parts.length > 2) {
                Http.sendError(
                        ex, 404, "No such resource: " + ex.getRequestURI().getPath());
            } else if (parts.length == 1 || parts[1].isEmpty()) {
                Http.sendJson(ex, 200, FileReports.directory(LegioFiles.on(legio, tree), path));
            } else if (parts[1].equals("stats")) {
                Http.sendJson(ex, 200, stats(LegioFiles.on(legio, tree)));
            } else if (parts[1].equals("download")) {
                FileDownload.send(ex, LegioFiles.on(legio, tree), path);
            } else {
                Http.sendError(
                        ex, 404, "No such resource: " + ex.getRequestURI().getPath());
            }
        } catch (NoSuchFileException e) {
            Http.sendError(ex, 404, "No such file or directory: " + e.getMessage());
        } catch (NotDirectoryException e) {
            Http.sendError(ex, 400, "Not a directory: " + e.getMessage());
        } catch (IllegalArgumentException e) {
            Http.sendError(ex, 400, e.getMessage());
        } catch (FileDownload.ClientDisconnectedException e) {
            log.debug("HTTP transfer cut short");
        } catch (IOException | RuntimeException e) {
            log.warn("HTTP {} {} failed", ex.getRequestMethod(), ex.getRequestURI(), e);
            if (ex.getResponseCode() < 0) Http.sendError(ex, 500, "File request failed: see the server log");
        }
    }

    private Json trees() throws IOException {
        Json json = new Json().object().name("trees").array();
        try (DirectoryStream<Path> roots =
                Files.newDirectoryStream(LegioFiles.fileSystem(legio).getPath("/"))) {
            List<String> names = new ArrayList<>();
            roots.forEach(p -> names.add(p.getFileName().toString()));
            names.stream().sorted().forEach(json::value);
        }
        return json.end().end();
    }

    private static Json stats(LegioFiles files) throws IOException {
        FileTreeStats s = files.stats();
        return new Json()
                .object()
                .field("tree", files.name())
                .name("stats")
                .object()
                .field("fileBlocks", s.fileBlocks())
                .field("storedBlocks", s.storedBlocks())
                .field("sharedBlocks", s.sharedBlocks())
                .field("pendingGenerations", s.pendingGenerations())
                .field("deduplicationRatio", s.deduplicationRatio())
                .end()
                .end();
    }
}
