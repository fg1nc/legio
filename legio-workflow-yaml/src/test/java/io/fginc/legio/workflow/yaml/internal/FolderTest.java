package io.fginc.legio.workflow.yaml.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.dataset.parquet.ParquetCodec;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.dataset.parquet.ParquetWriter;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/// The names of files that travel between members.
class FolderTest {
    private static final List<Column> COLUMNS = List.of(new Column("ville", Type.STRING));

    @TempDir
    Path files;

    @BeforeEach
    void giveTheDirectory() {
        System.setProperty(Folder.PROPERTY, files.toString());
    }

    @AfterEach
    void forgetTheDirectory() {
        System.clearProperty(Folder.PROPERTY);
    }

    @Test
    void namesAFileAlikeOnEverySystem() {
        var root = Path.of("partage");
        var file = root.resolve("ventes").resolve("2026-12-31").resolve("matin.csv");
        assertEquals("partage\\ventes\\2026-12-31\\matin.csv", backslashed(file).toString());
        for (String name : List.of(Folder.name(root, file), Folder.name(backslashed(root), backslashed(file)))) {
            assertEquals("ventes/2026-12-31/matin.csv", name);
            assertNull(Folder.refusal(name));
        }
        assertEquals("matin.csv", Folder.name(backslashed(file.getParent()), backslashed(file)));
    }

    @Test
    void listsNamesThatAnyMemberOpens() throws IOException {
        var folder = Files.createDirectories(files.resolve("ventes").resolve("2026-12-31"));
        for (String file : List.of("a", "B")) {
            Files.writeString(folder.resolve(file + ".csv"), "ville\nLyon\n");
            var schema = ParquetSchema.of(ParquetSchema.optional("ville", ParquetType.STRING));
            try (var out = Files.newOutputStream(folder.resolve(file + ".parquet"));
                    var parquet = new ParquetWriter(out, schema, ParquetCodec.UNCOMPRESSED, 10)) {
                parquet.write(List.of("Lyon"));
            }
        }
        for (String path : List.of("ventes/2026-12-31", "./ventes//2026-12-31/")) {
            var csv = new CsvFiles(path, ',', true, false, COLUMNS)
                    .splits().stream().map(CsvFiles.Part::path).toList();
            assertEquals(List.of("ventes/2026-12-31/B.csv", "ventes/2026-12-31/a.csv"), csv);
            var parquet = new ParquetFiles(path, COLUMNS)
                    .splits().stream().map(ParquetFiles.Group::path).toList();
            assertEquals(List.of("ventes/2026-12-31/B.parquet", "ventes/2026-12-31/a.parquet"), parquet);
            assertEquals(folder.resolve("B.csv"), Folder.resolve(csv.getFirst()));
            assertEquals(folder.resolve("B.parquet"), Folder.resolve(parquet.getFirst()));
        }
        var one = new CsvFiles("ventes/2026-12-31/a.csv", ',', true, false, COLUMNS).splits();
        assertEquals("ventes/2026-12-31/a.csv", one.getFirst().path());
    }

    @Test
    void refusesWhatLeavesTheDirectory() {
        for (String path : List.of(
                "/etc/passwd",
                "//serveur/partage/x.csv",
                "\\\\serveur\\partage\\x.csv",
                "C:/x.csv",
                "C:x.csv",
                "C:\\x.csv",
                "ventes\\x.csv",
                "ventes\\..\\..\\x.csv",
                "..",
                "../x.csv",
                "ventes/../../x.csv",
                "ventes/..")) {
            assertNotNull(Folder.refusal(path), path);
            assertThrows(IllegalArgumentException.class, () -> Folder.resolve(path), path);
        }
    }

    /// A `\` in the name of a file, which only some systems allow, is not taken for a folder.
    @Test
    void refusesAFileWhoseNameHoldsASeparator() {
        var file = Path.of("ventes").resolve("..\\..\\x.csv");
        if (file.getNameCount() > 2) return; // here, `\` is the separator
        assertNotNull(Folder.refusal(Folder.name(Path.of("ventes"), file)));
    }

    /// The same path on a system that separates folders with `\`.
    private static Path backslashed(Path path) {
        return (Path) Proxy.newProxyInstance(
                FolderTest.class.getClassLoader(), new Class<?>[] {Path.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("toString")) {
                        return String.join("\\", elements(path));
                    }
                    if (method.getName().equals("relativize")) {
                        return backslashed(Path.of(String.join("/", elements(path)))
                                .relativize(Path.of(String.join("/", elements((Path) arguments[0])))));
                    }
                    try {
                        var result = method.invoke(path, arguments);
                        if (result instanceof Path other) return backslashed(other);
                        if (result instanceof Iterator<?> elements) {
                            var each = new ArrayList<Path>();
                            elements.forEachRemaining(element -> each.add(backslashed((Path) element)));
                            return each.iterator();
                        }
                        return result;
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    private static List<String> elements(Path path) {
        var elements = new ArrayList<String>();
        for (var element : path) elements.add(element.toString());
        return elements;
    }
}
