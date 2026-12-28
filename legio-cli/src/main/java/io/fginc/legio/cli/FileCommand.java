package io.fginc.legio.cli;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;

/** File operands and local paths never travel as shell commands to a server. */
final class FileCommand {
    /** The property is the --file-tree option of legio-console, which cannot change the environment. */
    static final String DEFAULT_TREE =
            System.getProperty("LEGIO_FILE_TREE", System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo"));

    private FileCommand() {}

    static String tree(String tree) throws UsageException {
        if (tree.isBlank()
                || tree.equals(".")
                || tree.equals("..")
                || tree.contains("/")
                || tree.codePoints().anyMatch(Character::isISOControl)) throw new UsageException("invalid file tree");
        return tree;
    }

    static String run(LegioClient client, Command.Files command, String selected)
            throws IOException, InterruptedException, UsageException {
        String tree = tree(command.tree() == null ? selected : command.tree());
        String op = command.action();
        boolean upload = op.equals("upload");
        if (!upload && !op.equals("download"))
            return report(client.services(), op, tree, command.path(), command.target(), command.json());
        Path local = Path.of(upload ? command.path() : command.target());
        String path = upload ? command.target() : command.path();
        long start = System.nanoTime();
        long bytes = upload
                ? io.fginc.legio.operations.FileAccess.on(client.services())
                        .files(tree)
                        .upload(path, local)
                : io.fginc.legio.operations.FileAccess.on(client.services())
                        .files(tree)
                        .download(path, local);
        if (command.json()) return "{\"bytes\":" + bytes + "}";
        String remote = "legio:/" + tree + "/" + (path.startsWith("/") ? path.substring(1) : path);
        double seconds = Math.max(1, System.nanoTime() - start) / 1e9;
        return String.format(
                Locale.ROOT,
                "%sed %s -> %s: %s in %d ms, %.1f MB/s",
                op,
                upload ? local : remote,
                upload ? remote : local,
                size(bytes),
                Math.round(seconds * 1000),
                bytes / 1e6 / seconds);
    }

    private static String report(
            io.fginc.legio.api.Legio client, String action, String tree, String path, String target, boolean json)
            throws IOException, InterruptedException {
        if (action.equals("trees")) {
            var names = io.fginc.legio.operations.FileAccess.on(client).fileTrees();
            return json ? io.fginc.legio.operations.ServiceLines.set(names, true) : String.join("\n", names);
        }
        var files = io.fginc.legio.operations.FileAccess.on(client).files(tree);
        String clean = path.replaceAll("^/+|/+$", "");
        String uri = "legio:/" + tree + "/" + clean;
        String message;
        switch (action) {
            case "ls" -> {
                var items = files.directory(clean);
                if (json) {
                    var out = new com.google.gson.JsonObject();
                    out.addProperty("tree", tree);
                    out.addProperty("path", clean);
                    var rows = new com.google.gson.JsonArray();
                    for (var item : items.stream()
                            .sorted(java.util.Comparator.comparing((io.fginc.legio.operations.FileAccess.Item i) ->
                                            !i.info().directory())
                                    .thenComparing(io.fginc.legio.operations.FileAccess.Item::name))
                            .toList()) {
                        var row = new com.google.gson.JsonObject();
                        row.addProperty("name", item.name());
                        row.addProperty("path", clean.isEmpty() ? item.name() : clean + "/" + item.name());
                        row.addProperty("directory", item.info().directory());
                        row.addProperty(
                                "size",
                                item.info().directory() ? 0 : item.info().size());
                        row.addProperty("modified", item.info().modified().toString());
                        rows.add(row);
                    }
                    out.add("entries", rows);
                    return out.toString();
                }
                var out = new StringBuilder(uri + ": " + items.size() + (items.size() == 1 ? " entry" : " entries"));
                for (var item : items)
                    out.append("\n  ")
                            .append(
                                    item.info().directory()
                                            ? "dir  "
                                            : "file " + size(item.info().size()))
                            .append("  ")
                            .append(item.name());
                return out.toString();
            }
            case "stat" -> {
                var info = files.stat(path);
                if (!json)
                    return uri + " " + (info.directory() ? "directory" : "file") + " " + size(info.size()) + " "
                            + info.modified();
                var out = new com.google.gson.JsonObject();
                out.addProperty("path", path);
                out.addProperty("directory", info.directory());
                out.addProperty("size", info.size());
                out.addProperty("modified", info.modified().toString());
                return out.toString();
            }
            case "cat" -> {
                var view = files.preview(path);
                var text = view.text();
                if (json)
                    return "{\"text\":" + io.fginc.legio.operations.ServiceLines.quote(text) + ",\"truncated\":"
                            + view.truncated() + "}";
                return (text.endsWith("\n") ? text.substring(0, text.length() - 1) : text)
                        + (view.truncated() ? "\n[truncated at 64 KiB, use download]" : "");
            }
            case "rm" -> {
                files.delete(path);
                message = "deleted " + uri;
            }
            case "mkdir" -> {
                files.createDirectories(path);
                message = "created " + uri;
            }
            case "mv" -> {
                files.move(path, target);
                message = "moved " + uri + " -> legio:/" + tree + "/" + target.replaceAll("^/+|/+$", "");
            }
            default -> throw new IllegalArgumentException("Unknown action");
        }
        return json ? "true" : message;
    }

    private static String size(long n) {
        return n < 1024
                ? n + " B"
                : String.format(
                        Locale.ROOT, n < 1048576 ? "%.1f KiB" : "%.1f MiB", n / (n < 1048576 ? 1024.0 : 1048576.0));
    }
}
