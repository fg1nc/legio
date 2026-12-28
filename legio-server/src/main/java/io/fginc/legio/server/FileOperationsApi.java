package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.files.api.LegioFiles;
import java.io.IOException;
import java.util.Objects;

/** Cluster paths only. The caller opens its own local files. */
record FileOperationsApi(LegioNode node) {
    void handle(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String op = ex.getRequestURI().getRawPath().substring("/file-ops/".length());
        try {
            String tree = Objects.requireNonNullElse(Http.queryParameter(ex, "tree"), "");
            String path = Objects.requireNonNullElse(Http.queryParameter(ex, "path"), "");

            if (!op.equals("trees") && tree.isBlank()) throw new IllegalArgumentException();
            if (!op.equals("trees") && !op.equals("ls") && !op.equals("directory") && path.isEmpty())
                throw new IllegalArgumentException();
            String result;
            switch (ex.getRequestMethod() + " " + op) {
                case "GET trees" ->
                    result = ServiceWire.fields(LegioFiles.trees(node).toArray());
                case "GET ls" ->
                    result = ServiceWire.fields(
                            LegioFiles.on(node, tree).list(path).toArray());
                case "GET directory" ->
                    result = LegioFiles.on(node, tree).directory(path).stream()
                            .map(i -> ServiceWire.fields(
                                    i.name(),
                                    i.info().directory(),
                                    i.info().size(),
                                    i.info().modified()))
                            .collect(java.util.stream.Collectors.joining("\n"));
                case "GET stat" -> {
                    var info = LegioFiles.on(node, tree).stat(path);
                    result = ServiceWire.fields(info.directory(), info.size(), info.modified());
                }
                case "GET cat" -> {
                    var preview = LegioFiles.on(node, tree).preview(path);
                    result = ServiceWire.fields(preview.text(), preview.truncated());
                }
                case "POST mkdir" -> {
                    LegioFiles.on(node, tree).createDirectories(path);
                    result = "true";
                }
                case "DELETE rm" -> {
                    LegioFiles.on(node, tree).delete(path);
                    result = "true";
                }
                case "POST mv" -> {
                    String target = Http.queryParameter(ex, "target");
                    if (target == null || target.isEmpty()) throw new IllegalArgumentException();
                    LegioFiles.on(node, tree).move(path, target);
                    result = "true";
                }
                case "PUT upload" ->
                    result = Long.toString(LegioFiles.on(node, tree).upload(path, ex.getRequestBody()));
                default -> {
                    Http.sendError(ex, 405, "Unknown file operation");
                    return;
                }
            }
            Http.send(ex, 200, result, "text/plain");
        } catch (IllegalArgumentException exn) {
            Http.sendError(ex, 400, "Invalid file operation");
        } catch (java.nio.file.NoSuchFileException exn) {
            Http.sendError(ex, 404, "Path not found");
        } catch (java.nio.file.FileSystemException exn) {
            Http.sendError(ex, 409, "Incompatible path or nonempty directory");
        } catch (IOException | RuntimeException exn) {
            if (storageFull(exn)) {
                Http.sendError(
                        ex,
                        507,
                        "File storage full, nothing was written: delete files, add members, or raise"
                                + " LEGIO_FILES_MAX_BYTES on the members");
            } else {
                Http.sendError(ex, 500, "File transfer failed, retry the operation");
            }
        }
    }

    /** Whether a member's block store refused the write for lack of room, as its reason says. */
    private static boolean storageFull(Throwable error) {
        for (Throwable e = error; e != null; e = e.getCause()) {
            if (e.getMessage() != null && e.getMessage().contains("Block store full")) return true;
        }
        return false;
    }
}
