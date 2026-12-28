package io.fginc.legio.reports;

import io.fginc.legio.files.api.LegioFiles;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** File tree reports shared by the web console of the server and the local page of the console. */
public final class FileReports {

    private FileReports() {}

    /**
     * A directory's content, directories first, then by name: {@code {"tree":"docs","path":"reports/2026",
     * "entries":[{"name":"q4.pdf","path":"reports/2026/q4.pdf","directory":false,"size":18342,
     * "modified":"2026-12-20T10:15:30Z"}]}}. An entry deleted while listing is left out.
     *
     * @param path the directory, without leading or trailing {@code /}; {@code ""} for the root
     * @throws NoSuchFileException when nothing is at {@code path}
     * @throws NotDirectoryException when {@code path} is a file
     */
    public static Json directory(LegioFiles files, String path) throws IOException {
        if (!path.isEmpty() && !files.attributes(path).isDirectory()) {
            throw new NotDirectoryException(path);
        }
        record Item(String name, String path, BasicFileAttributes attributes) {}
        List<Item> items = new ArrayList<>();
        for (String name : files.list(path)) {
            String child = path.isEmpty() ? name : path + "/" + name;
            try {
                items.add(new Item(name, child, files.attributes(child)));
            } catch (NoSuchFileException e) {
                // deleted between the listing and now
            }
        }
        items.sort(Comparator.comparing((Item item) -> !item.attributes().isDirectory())
                .thenComparing(Item::name));
        Json json = new Json()
                .object()
                .field("tree", files.name())
                .field("path", path)
                .name("entries")
                .array();
        for (Item item : items) {
            BasicFileAttributes a = item.attributes();
            json.object()
                    .field("name", item.name())
                    .field("path", item.path())
                    .field("directory", a.isDirectory())
                    .field("size", a.isDirectory() ? 0 : a.size())
                    .field("modified", a.lastModifiedTime().toInstant().toString())
                    .end();
        }
        return json.end().end();
    }

    /** Only outer slashes are separators. Whitespace belongs to the name. Null denotes the root. */
    public static String normalize(String path) {
        if (path == null) return "";
        int start = 0;
        int end = path.length();
        while (start < end && path.charAt(start) == '/') start++;
        while (end > start && path.charAt(end - 1) == '/') end--;
        return path.substring(start, end);
    }

    public static String size(long bytes) {
        return io.fginc.legio.operations.ServiceLines.size(bytes);
    }
}
