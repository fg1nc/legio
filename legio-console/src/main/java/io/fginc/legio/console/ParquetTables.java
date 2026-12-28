package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.parquet.ParquetFile;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.sql.SqlType;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;

/**
 * The tables of SQL Studio: each directory of the cluster's file trees that holds Parquet files, as
 * {@link io.fginc.legio.dataset.parquet.ParquetSource} reads it. The page's terminal already opens every tree, so all of
 * them are looked through.
 */
final class ParquetTables {

    private static final String EXTENSION = ".parquet";
    /** Directories listed and entries examined, for all the trees: each asks the cluster. */
    static final int MAX_LOOKUPS = 2_000;

    private static final int MAX_DEPTH = 8;
    private static final int MAX_TABLES = 200;
    /** Footers read to describe a table. A query checks every file again. */
    private static final int MAX_FOOTERS = 100;

    private final LegioNode legio;
    private final int maxLookups;

    ParquetTables(LegioNode legio, int maxLookups) {
        this.legio = legio;
        this.maxLookups = maxLookups;
    }

    /**
     * @param path  the tree, then the directory in it
     * @param files how many files it has
     */
    record Table(String path, int files) {
        /** What queries call it. */
        String name() {
            String last = path.substring(path.lastIndexOf('/') + 1);
            // Other tools name a directory of part files ventes.parquet.
            return last.length() > EXTENSION.length() && last.endsWith(EXTENSION)
                    ? last.substring(0, last.length() - EXTENSION.length())
                    : last;
        }
    }

    /** @param complete false when there was too much to look through */
    record Found(List<Table> tables, boolean complete) {}

    /**
     * @param type   null when queries cannot read the column
     * @param stored what the file holds
     */
    record Column(String name, SqlType type, String stored) {}

    /**
     * What the files of a table say.
     *
     * @param location  what a source reads
     * @param checked   how many files were opened
     * @param rows      in the files opened
     * @param different the first file whose columns are not those of the first one, or null
     */
    record Described(String location, List<Column> columns, int files, int checked, long rows, String different) {}

    // --- tables -------------------------------------------------------------------------------

    /** The tables of all the trees, by path. */
    Found find() throws IOException {
        Search search = new Search(maxLookups);
        for (String tree : LegioFiles.trees(legio)) {
            if (tree.equals(SqlDownloads.TREE)) continue;
            search.directory(LegioFiles.on(legio, tree), "", 0);
        }
        search.found.sort(Comparator.comparing(Table::path));
        return new Found(List.copyOf(search.found), search.complete);
    }

    private static final class Search {
        final List<Table> found = new ArrayList<>();
        boolean complete = true;
        private int lookups;

        Search(int lookups) {
            this.lookups = lookups;
        }

        private boolean spend() {
            if (lookups == 0 || found.size() == MAX_TABLES) complete = false;
            else lookups--;
            return complete;
        }

        void directory(LegioFiles tree, String path, int depth) throws IOException {
            if (depth > MAX_DEPTH) complete = false;
            if (!complete || !spend()) return;
            List<String> names;
            try {
                names = tree.list(path).stream().filter(ParquetTables::visible).toList();
            } catch (IOException e) {
                if (!path.isEmpty() && !tree.exists(path)) return; // deleted since its parent was listed
                throw e;
            }
            boolean table = false;
            for (String name : names) {
                boolean parquet = name.endsWith(EXTENSION);
                if (parquet && table) continue; // one file is enough: the others are not examined
                if (!spend()) break;
                String child = path.isEmpty() ? name : path + "/" + name;
                boolean directory;
                try {
                    directory = tree.attributes(child).isDirectory();
                } catch (NoSuchFileException e) {
                    continue; // deleted since the listing
                }
                if (directory) directory(tree, child, depth + 1);
                else table |= parquet;
            }
            if (table) {
                int files =
                        (int) names.stream().filter(n -> n.endsWith(EXTENSION)).count();
                found.add(new Table(path.isEmpty() ? tree.name() : tree.name() + "/" + path, files));
            }
        }
    }

    /** As a source sees them: a write in progress has hidden files. */
    private static boolean visible(String name) {
        return !name.startsWith(".") && !name.startsWith("_");
    }

    // --- columns ------------------------------------------------------------------------------

    /**
     * Reads the footers of a table.
     *
     * @param path the tree, then a directory or a file in it
     * @throws NoSuchFileException      when there is no Parquet file there
     * @throws IllegalArgumentException when a file cannot be read as Parquet, or the path is not one
     */
    Described describe(String path) throws IOException {
        int slash = path.indexOf('/');
        String name = slash < 0 ? path : path.substring(0, slash);
        String target = slash < 0 ? "" : path.substring(slash + 1);
        // Opening a tree would create it.
        if (!LegioFiles.trees(legio).contains(name)) throw new NoSuchFileException(path);
        LegioFiles tree = LegioFiles.on(legio, name);
        List<String> files = new ArrayList<>();
        if (!target.isEmpty() && !tree.attributes(target).isDirectory()) {
            files.add(target);
        } else {
            for (String file : tree.list(target)) {
                if (visible(file) && file.endsWith(EXTENSION)) files.add(target.isEmpty() ? file : target + "/" + file);
            }
        }
        files.sort(null);

        List<Column> columns = null;
        String different = null;
        long rows = 0;
        int checked = 0;
        for (String file : files) {
            if (checked == MAX_FOOTERS) break;
            if (tree.attributes(file).isDirectory()) continue;
            List<Column> own = new ArrayList<>();
            try (ParquetFile parquet = ParquetFile.open(tree.path(file))) {
                for (ParquetSchema.Column column : parquet.schema().columns()) {
                    own.add(column(column, parquet.annotation(column.name()).orElse(null)));
                }
                parquet.unreadColumns().forEach((column, kind) -> own.add(new Column(column, null, kind)));
                rows += parquet.rows();
            } catch (IOException e) {
                throw new IllegalArgumentException("Cannot read " + name + "/" + file + ": " + e.getMessage(), e);
            }
            checked++;
            if (columns == null) columns = own;
            else if (different == null && !new HashSet<>(columns).equals(new HashSet<>(own))) {
                different = file.substring(file.lastIndexOf('/') + 1);
            }
        }
        if (columns == null) throw new NoSuchFileException(path);
        Path location = tree.path(target);
        return new Described(location.toUri().toString(), List.copyOf(columns), files.size(), checked, rows, different);
    }

    /** With the type {@code legio-sql} accepts for a Parquet column. */
    private static Column column(ParquetSchema.Column column, String annotation) {
        if (annotation != null) return new Column(column.name(), null, annotation);
        SqlType type = switch (column.type()) {
            case BOOLEAN -> SqlType.BOOLEAN;
            case INT32 -> SqlType.INTEGER;
            case INT64 -> SqlType.BIGINT;
            case FLOAT, DOUBLE -> SqlType.DOUBLE;
            case STRING -> SqlType.VARCHAR;
            case DATE -> SqlType.DATE;
            case DECIMAL ->
                column.precision() > SqlType.MAX_PRECISION ? null : SqlType.decimal(column.precision(), column.scale());
            case BINARY -> null;
        };
        String digits = column.precision() == 0 ? "" : "(" + column.precision() + ", " + column.scale() + ")";
        return new Column(column.name(), type, column.type() + digits);
    }
}
