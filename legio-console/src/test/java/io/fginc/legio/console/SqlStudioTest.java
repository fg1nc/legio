package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.dataset.api.DatasetDiagnostics;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSink;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlStep.JoinStrategy;
import io.fginc.legio.sql.SqlType;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The Parquet tables SQL Studio finds, their columns, its routes and its tab. */
class SqlStudioTest {

    private static final ParquetSchema SALES = ParquetSchema.of(
            ParquetSchema.required("ville", ParquetType.STRING), ParquetSchema.optionalDecimal("montant", 12, 2));

    private static final String CLUSTER = "sql-web-" + UUID.randomUUID();
    private static LegioNode node;

    @TempDir
    Path dir;

    @BeforeAll
    static void start() throws Exception {
        node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(CLUSTER)
                .port(TestPorts.free(1)[0])
                .publicAddress("127.0.0.1")
                .persistIdentity(false)
                .multicast(false)
                .banner(false)
                .build());
        Datasets.on(node)
                .fromCollection(
                        List.of(
                                Row.of(SALES.names(), "Paris", new BigDecimal("12.50")),
                                Row.of(SALES.names(), "Paris", new BigDecimal("7.50")),
                                Row.of(SALES.names(), "Lyon", new BigDecimal("9.00"))),
                        3)
                .write(ParquetSink.to(location("data/ventes"), SALES));
        ParquetSchema all = ParquetSchema.of(
                ParquetSchema.optional("<b>vrai</b>", ParquetType.BOOLEAN),
                ParquetSchema.optional("i", ParquetType.INT32),
                ParquetSchema.optional("l", ParquetType.INT64),
                ParquetSchema.optional("f", ParquetType.FLOAT),
                ParquetSchema.optional("d", ParquetType.DOUBLE),
                ParquetSchema.optional("jour", ParquetType.DATE),
                ParquetSchema.optional("octets", ParquetType.BINARY),
                ParquetSchema.optionalDecimal("large", 40, 2));
        write("data/a b/types.parquet", all, 1, Row.of(all.names(), true, 1, 2L, 3f, 4d, null, null, null));
        LegioFiles.on(node, "data").createDirectories("notes");
        LegioFiles.on(node, "data").createDirectories("_tmp");
        LegioFiles.on(node, "data").createDirectories("casse");
        LegioFiles.on(node, "data").write("notes/lisez.txt", new ByteArrayInputStream(new byte[] {1}));
        LegioFiles.on(node, "data").write("_tmp/x.parquet", new ByteArrayInputStream(new byte[] {1}));
        LegioFiles.on(node, "data").write("casse/x.parquet", new ByteArrayInputStream(new byte[] {1}));
    }

    private static void write(String directory, ParquetSchema schema, int files, Row row) {
        Datasets.on(node).range(0, files, files).map(i -> row).write(ParquetSink.to(location(directory), schema));
    }

    private static String location(String path) {
        int slash = path.indexOf('/');
        return LegioFiles.on(node, path.substring(0, slash))
                .path(path.substring(slash + 1))
                .toUri()
                .toString();
    }

    private static SqlQueries studio() {
        return new SqlQueries(node, JdbcTables.NONE);
    }

    @AfterAll
    static void stop() {
        node.close();
    }

    @Test
    void eachDirectoryOfParquetFilesIsATable() throws Exception {
        assertEquals(
                "{\"tables\":["
                        + "{\"name\":\"types\",\"path\":\"data/a b/types.parquet\",\"files\":1},"
                        + "{\"name\":\"casse\",\"path\":\"data/casse\",\"files\":1},"
                        + "{\"name\":\"ventes\",\"path\":\"data/ventes\",\"files\":3}],\"complete\":true}",
                studio().tables().toString());
    }

    @Test
    void aSearchCutShortSaysSo() throws Exception {
        String cut = new SqlQueries(node, JdbcTables.NONE, 2, SqlQueries.TIMEOUT, 1)
                .tables()
                .toString();
        assertTrue(cut.endsWith("\"complete\":false}"), cut);
    }

    @Test
    void theFilesGiveTheColumns() throws Exception {
        var tables = studio();
        assertEquals(
                "{\"path\":\"data/ventes\",\"columns\":[{\"name\":\"ville\",\"type\":\"VARCHAR\"},"
                        + "{\"name\":\"montant\",\"type\":\"DECIMAL(12, 2)\"}],\"files\":3,\"checked\":3,\"rows\":3}",
                tables.table("data/ventes").toString());
        String types = tables.table("data/a b/types.parquet").toString();
        for (String expected : List.of(
                "vrai</b>\",\"type\":\"BOOLEAN\"",
                "\"i\",\"type\":\"INTEGER\"",
                "\"l\",\"type\":\"BIGINT\"",
                "\"f\",\"type\":\"DOUBLE\"",
                "\"d\",\"type\":\"DOUBLE\"",
                "\"jour\",\"type\":\"DATE\"",
                "\"octets\",\"unsupported\":\"BINARY\"",
                "\"large\",\"unsupported\":\"DECIMAL(40, 2)\"")) {
            assertTrue(types.replace("\\u003c", "<").contains(expected), expected + " in " + types);
        }
    }

    @Test
    void aFileWithOtherColumnsIsNamed() throws Exception {
        ParquetSchema other = ParquetSchema.of(ParquetSchema.required("ville", ParquetType.INT32));
        write("mix/a", SALES, 1, Row.of(SALES.names(), "Lyon", null));
        write("mix/b", other, 1, Row.of(other.names(), 1));
        try {
            LegioFiles.on(node, "mix").move("b/part-00000.parquet", "a/part-00001.parquet");
            String mixed = studio().table("mix/a").toString();
            assertTrue(mixed.endsWith("\"different\":\"part-00001.parquet\"}"), mixed);
        } finally {
            for (String file : List.of("a/part-00000.parquet", "a/part-00001.parquet")) {
                LegioFiles.on(node, "mix").delete(file);
            }
        }
    }

    @Test
    void whatIsNotATableIsNotFound() throws Exception {
        var tables = studio();
        for (String path : List.of("", "absent", "absent/x", "data", "data/absent", "data/notes")) {
            assertThrows(NoSuchFileException.class, () -> tables.table(path), path);
        }
        assertThrows(IllegalArgumentException.class, () -> tables.table("data/../ventes"));
        assertFalse(LegioFiles.trees(node).contains("absent"), "asking creates no tree");
    }

    // --- queries ------------------------------------------------------------------------------

    private static final String TOTALS =
            "SELECT ville, COUNT(*) AS nb, SUM(montant) AS total FROM # GROUP BY ville HAVING SUM(montant) >= 10";

    private static final String PARIS = "\"columns\":[{\"name\":\"ville\",\"type\":\"VARCHAR\"},"
            + "{\"name\":\"nb\",\"type\":\"BIGINT\"},{\"name\":\"total\",\"type\":\"DECIMAL(38, 2)\"}],"
            + "\"rows\":[[\"Paris\",\"2\",\"20.00\"]],\"truncated\":false}";

    /** The state once the query has ended. */
    private static String run(SqlStudio studio, String sql) throws Exception {
        return run(studio, sql, SqlStudio.Joins.AUTO);
    }

    private static String run(SqlStudio studio, String sql, SqlStudio.Joins joins) throws Exception {
        studio.run(sql, joins);
        return ended(studio);
    }

    private static String ended(SqlStudio studio) throws Exception {
        long deadline = System.nanoTime() + 60_000_000_000L;
        String state = studio.state().toString();
        while (state.contains("\"state\":\"running\"")) {
            assertTrue(System.nanoTime() < deadline, state);
            Thread.sleep(20);
            state = studio.state().toString();
        }
        return state;
    }

    @Test
    void aQueryNamesATableOrALocation() throws Exception {
        try (var studio = studio()) {
            String file = LegioFiles.on(node, "data").list("ventes").stream()
                    .filter(f -> f.endsWith(".parquet"))
                    .findFirst()
                    .orElseThrow();
            for (String table : List.of("ventes", "VENTES", "\"legio:/data/ventes\"", "\"data/ventes/\"")) {
                String state = run(studio, TOTALS.replace("#", table));
                assertTrue(state.contains("\"state\":\"done\"") && state.endsWith(PARIS), table + ": " + state);
                assertTrue(state.contains("\"job\":\""), state);
            }
            String one = run(studio, "SELECT COUNT(*) AS n FROM \"legio:/data/ventes/" + file + "\"");
            assertTrue(one.contains("\"rows\":[[\"1\"]]"), one);
            String joined = run(
                    studio, "SELECT COUNT(*) AS n FROM ventes a JOIN \"legio:/data/ventes\" b ON a.ville = b.ville");
            assertTrue(joined.contains("\"rows\":[[\"5\"]]"), joined);
            String empty = run(studio, "SELECT ville, montant FROM ventes WHERE montant > 100");
            assertTrue(
                    empty.endsWith("\"columns\":[{\"name\":\"ville\",\"type\":\"VARCHAR\"},"
                            + "{\"name\":\"montant\",\"type\":\"DECIMAL(12, 2)\"}],\"rows\":[],\"truncated\":false}"),
                    empty);
            String nulls = run(studio, "SELECT jour FROM types");
            assertTrue(nulls.contains("{\"name\":\"jour\",\"type\":\"DATE\"}],\"rows\":[[null]]"), nulls);
        }
    }

    @Test
    void aRefusedQuerySaysWhyAndTheNextOneRuns() throws Exception {
        try (var studio = studio()) {
            assertEquals("{\"state\":\"none\"}", studio.state().toString());
            for (String[] refused : new String[][] {
                {"SELECT vile FROM ventes", "line 1, column 8"},
                {"SELECT * FROM absente", "absente"},
                {"SELECT * FROM \"legio:/data/absente\"", "No Parquet file in legio:/data/absente"},
                {"SELECT * FROM casse", "Cannot read data/casse/x.parquet"},
                {"DELETE FROM ventes", "SQL"},
                {"SELECT ville FROM ventes; SELECT ville FROM ventes", "SQL"},
                {"SELECT octets FROM types", "octets"},
                {"SELECT 1 / 0 AS x FROM ventes", "ero"},
            }) {
                String state = run(studio, refused[0]);
                assertTrue(
                        state.contains("\"state\":\"failed\"") && state.contains(refused[1]),
                        refused[0] + ": " + state);
            }
            assertTrue(run(studio, TOTALS.replace("#", "ventes")).endsWith(PARIS));
        }
    }

    @Test
    void theColumnsLeftOutAreNamed() throws Exception {
        try (var studio = studio()) {
            String ignored = "\"ignored\":[\"octets (BINARY)\",\"large (DECIMAL(40, 2))\"]";
            String all = run(studio, "SELECT * FROM types");
            assertTrue(all.contains("\"state\":\"done\"") && all.contains(ignored), all);
            assertFalse(all.contains("\"name\":\"octets\""), all);
            String refused = run(studio, "SELECT octets FROM types");
            assertTrue(refused.contains("\"state\":\"failed\"") && refused.contains(ignored), refused);
            assertFalse(run(studio, "SELECT * FROM ventes").contains("ignored"));
        }
    }

    @Test
    void nestedColumnsDoNotHideTheOthers() throws Exception {
        // In a directory the list of tables leaves out.
        try (var studio = studio();
                var file = SqlStudioTest.class.getResourceAsStream("/nested.parquet")) {
            LegioFiles.on(node, "data").createDirectories("_nested");
            LegioFiles.on(node, "data").write("_nested/x.parquet", file);
            String all = run(studio, "SELECT * FROM \"legio:/data/_nested/x.parquet\"");
            assertTrue(all.contains("\"ignored\":[\"mots (LIST)\",\"lieu (STRUCT)\"]"), all);
            assertTrue(all.contains("\"rows\":[[\"1\",\"Lyon\"],[\"2\",\"Paris\"]]"), all);
        }
    }

    @Test
    void aMemberWithoutLegioSqlIsExplained() {
        String missing = "io.fginc.legio.sql.internal.exec.RowReader";
        for (Throwable failure : List.of(
                new RuntimeException("task 0", new ClassNotFoundException(missing)),
                new RuntimeException("java.lang.ClassNotFoundException: " + missing))) {
            assertTrue(SqlQueries.message(failure).contains("has no legio-sql"), failure::toString);
        }
        assertEquals("com.acme.A", SqlQueries.message(new ClassNotFoundException("com.acme.A")));
    }

    @Test
    void thePlanRunsNothing() throws Exception {
        try (var studio = studio()) {
            String plan = studio.explain(TOTALS.replace("#", "ventes"), SqlStudio.Joins.AUTO)
                    .toString();
            String stage = ",\"stage\":";
            assertTrue(
                    plan.startsWith("{\"steps\":[{\"kind\":\"read\",\"table\":\"ventes\",\"name\":\"ventes\","
                            + "\"columns\":[\"ville\",\"montant\"],\"pushed\":[],\"remaining\":[]" + stage + "0},"
                            + "{\"kind\":\"group\",\"keys\":[\"ville\"],\"aggregates\":[\"COUNT(*)\",\"SUM(montant)\"]"
                            + stage + "1},"
                            + "{\"kind\":\"having\",\"conditions\":[\"SUM(montant) >= 10\"]" + stage + "1},"
                            + "{\"kind\":\"result\",\"columns\":["),
                    plan);
            assertTrue(plan.contains("\"plan\":\"Stage 0") && !plan.contains("ignored"), plan);
            String joined = studio.explain(
                            "SELECT a.ville FROM ventes a LEFT JOIN types b ON a.montant = b.i WHERE a.montant > 1",
                            SqlStudio.Joins.AUTO)
                    .toString();
            assertTrue(joined.contains("\"kind\":\"join\",\"type\":\"LEFT\",\"strategy\":\""), joined);
            assertTrue(joined.contains("\"left\":[\"a\"],\"right\":[\"b\"]") && !joined.contains("stage\""), joined);
            assertTrue(joined.contains("\"ignored\":[\"octets (BINARY)\""), joined);
            assertEquals("{\"state\":\"none\"}", studio.state().toString());
        }
    }

    @Test
    void onlyTheFirstRowsAreKept() throws Exception {
        ParquetSchema ids = ParquetSchema.of(ParquetSchema.required("id", ParquetType.INT64));
        Datasets.on(node)
                .range(0, 1_000, 4)
                .map(i -> Row.of(List.of("id"), 9_007_199_254_740_993L))
                .write(ParquetSink.to(location("many/ids"), ids));
        try (var studio = studio()) {
            String state = run(studio, "SELECT id FROM ids");
            assertTrue(state.endsWith("\"truncated\":true}"), state);
            assertEquals(SqlQueries.MAX_ROWS, state.split("\\[\"9007199254740993\"\\]", -1).length - 1);
        } finally {
            for (String file : LegioFiles.on(node, "many").list("ids"))
                LegioFiles.on(node, "many").delete("ids/" + file);
        }
    }

    /** Fewer characters than the limit, more bytes once encoded or escaped. */
    @Test
    void theRowsSentStayUnderTheLimit() throws Exception {
        ParquetSchema texts = ParquetSchema.of(ParquetSchema.required("t", ParquetType.STRING));
        for (String character : List.of("é", "\"", "\n")) {
            Datasets.on(node)
                    .range(0, SqlQueries.MAX_ROWS, 1)
                    .map(i -> Row.of(List.of("t"), character.repeat(4_000)))
                    .write(ParquetSink.to(location("many/texts"), texts));
            try (var studio = studio()) {
                String state = run(studio, "SELECT t FROM texts");
                assertTrue(state.endsWith("\"truncated\":true}"), character);
                String rows = state.substring(state.indexOf("\"rows\":[") + 8, state.lastIndexOf("],\"truncated\""));
                int bytes = rows.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
                assertTrue(bytes <= SqlQueries.MAX_BYTES && bytes > SqlQueries.MAX_BYTES * 9 / 10, character + bytes);
            } finally {
                for (String file : LegioFiles.on(node, "many").list("texts"))
                    LegioFiles.on(node, "many").delete("texts/" + file);
            }
        }
    }

    @Test
    void aQueryTooLongIsStopped() throws Exception {
        ParquetSchema same = ParquetSchema.of(ParquetSchema.required("k", ParquetType.INT32));
        Datasets.on(node)
                .range(0, 3_000, 1)
                .map(i -> Row.of(List.of("k"), 1))
                .write(ParquetSink.to(location("many/same"), same));
        try (var studio =
                new SqlQueries(node, JdbcTables.NONE, ParquetTables.MAX_LOOKUPS, java.time.Duration.ZERO, 1)) {
            // Nine million pairs: a small query could end before a busy machine stops it.
            String state = run(studio, "SELECT COUNT(*) AS n FROM same a JOIN same b ON a.k = b.k");
            assertTrue(state.contains("\"state\":\"timeout\"") && !state.contains("rows"), state);
        } finally {
            for (String file : LegioFiles.on(node, "many").list("same"))
                LegioFiles.on(node, "many").delete("same/" + file);
        }
    }

    // --- joins --------------------------------------------------------------------------------

    private static final String ORDERS =
            "SELECT a.id, b.nom FROM achats a JOIN acheteurs b ON a.client = b.client WHERE a.id < 60";

    /** Purchases of clients 0 to 9, or of none; clients 5 to 14, each twice, whose texts are {@code length} long. */
    private static void orders(int length) {
        ParquetSchema orders = ParquetSchema.of(
                ParquetSchema.required("id", ParquetType.INT32), ParquetSchema.optional("client", ParquetType.INT32));
        ParquetSchema clients = ParquetSchema.of(
                ParquetSchema.required("client", ParquetType.INT32),
                ParquetSchema.required("nom", ParquetType.STRING),
                ParquetSchema.required("note", ParquetType.STRING));
        Datasets.on(node)
                .range(0, 2_000, 3)
                .map(i -> Row.of(orders.names(), i.intValue(), i % 7 == 0 ? null : (int) (i % 10)))
                .write(ParquetSink.to(location("joins/achats"), orders));
        Datasets.on(node)
                .range(0, 20, 2)
                .map(i -> Row.of(
                        clients.names(), (int) (5 + i % 10), "client " + i % 10, ("n" + i % 10).repeat(length / 2)))
                .write(ParquetSink.to(location("joins/acheteurs"), clients));
    }

    private static void forgetOrders() throws Exception {
        for (String table : List.of("achats", "acheteurs")) {
            for (String file : LegioFiles.on(node, "joins").list(table))
                LegioFiles.on(node, "joins").delete(table + "/" + file);
        }
    }

    private static List<String> rows(String state) {
        assertTrue(state.contains("\"state\":\"done\"") && state.endsWith("\"truncated\":false}"), state);
        return java.util.regex.Pattern.compile("\\[\"[^\\[\\]]*\\]")
                .matcher(state.substring(state.indexOf("\"rows\":[")))
                .results()
                .map(java.util.regex.MatchResult::group)
                .sorted()
                .toList();
    }

    @Test
    void eachChoiceGivesTheSameRowsAndSaysWhatItDid() throws Exception {
        orders(2);
        try (var other = LegioNode.start(LegioConfig.builder()
                        .service(Datasets.SERVICE)
                        .clusterName(CLUSTER)
                        .port(TestPorts.free(1)[0])
                        .publicAddress("127.0.0.1")
                        .seeds("127.0.0.1:" + node.localMember().port())
                        .persistIdentity(false)
                        .multicast(false)
                        .liteMember(true)
                        .banner(false)
                        .build());
                var studio = studio()) {
            assertEquals(2, other.members().size());
            String auto = run(studio, ORDERS);
            String copied =
                    "\"joins\":[{\"left\":[\"a\"],\"right\":[\"b\"],\"planned\":\"COPY_RIGHT\",\"used\":\"COPY_RIGHT\"}]";
            assertTrue(auto.contains("\"requested\":\"AUTO\"") && auto.contains(copied), auto);
            // Ids 0 to 59 without the multiples of 7, for clients 5 to 9, each there twice.
            assertEquals(50, rows(auto).size(), auto);
            String shuffled = run(studio, ORDERS, SqlStudio.Joins.REDISTRIBUTE);
            assertEquals(rows(auto), rows(shuffled));
            assertTrue(shuffled.contains("\"planned\":\"REDISTRIBUTE\",\"used\":\"REDISTRIBUTE\"}]"), shuffled);
            assertEquals(rows(auto), rows(run(studio, ORDERS, SqlStudio.Joins.COPY)));

            String runs = studio.state().toString();
            for (SqlStudio.Joins choice : SqlStudio.Joins.values()) {
                assertTrue(
                        java.util.regex.Pattern.compile("\\{\"requested\":\"" + choice
                                        + "\",\"millis\":\\d+,\"used\":\\[\"\\w+\"\\],\"abandoned\":false,"
                                        + "\"writtenBytes\":[1-9]\\d*,\"receivedBytes\":\\d+\\}")
                                .matcher(runs)
                                .find(),
                        choice + ": " + runs);
            }
            // Another query is not compared with this one, and one without a join is not measured.
            String next = run(studio, ORDERS + " AND a.id > 3");
            assertEquals(2, next.split("\"requested\"", -1).length - 1, next);
            assertFalse(run(studio, "SELECT id FROM achats WHERE id < 5").contains("\"runs\""));
        } finally {
            forgetOrders();
        }
    }

    /** The texts are far longer than the 40 bytes expected: 20 MB for a limit of 16 MiB. */
    @Test
    void aCopyGivenUpIsSaid() throws Exception {
        orders(1_000_000);
        // The text is only sent when the result needs it.
        String sql = ORDERS.replace("b.nom", "b.nom, CASE WHEN b.note > b.nom THEN 1 ELSE 0 END AS apres");
        try (var studio = studio()) {
            assertTrue(studio.explain(sql, SqlStudio.Joins.AUTO).toString().contains("\"strategy\":\"COPY_RIGHT\""));
            assertTrue(studio.explain(sql, SqlStudio.Joins.REDISTRIBUTE)
                    .toString()
                    .contains("\"strategy\":\"REDISTRIBUTE\""));
            String abandoned = run(studio, sql);
            assertTrue(
                    abandoned.contains("\"planned\":\"COPY_RIGHT\",\"used\":\"REDISTRIBUTE\"}]")
                            && abandoned.contains("\"used\":[\"REDISTRIBUTE\"],\"abandoned\":true,\"writtenBytes\":"),
                    abandoned);
            String copied = run(studio, sql, SqlStudio.Joins.COPY);
            assertTrue(copied.contains("\"planned\":\"COPY_RIGHT\",\"used\":\"COPY_RIGHT\"}]"), copied);
            assertEquals(rows(abandoned), rows(copied));
            assertEquals(rows(abandoned), rows(run(studio, sql, SqlStudio.Joins.REDISTRIBUTE)));
        }
        try (var web = page()) {
            browse(
                    web,
                    "given-up",
                    List.of(
                            "#sql",
                            "(() => { const e = window.monaco?.editor.getEditors()[0]; if (!e) return false;"
                                    + " if (!window.sent) { window.sent = true; e.setValue('" + sql
                                    + "'); document.querySelector('#sql-run').click(); }"
                                    + " const t = document.querySelector('.sql-runs')?.innerText ?? '';"
                                    + " return t.includes('Prévu : copier b') && t.includes('Utilisé : redistribuer')"
                                    + " && t.includes('Copie abandonnée') && t.includes('Mio'); })()"));
        } finally {
            forgetOrders();
        }
    }

    @Test
    void whatWasNotMeasuredIsNotZero() {
        List<JoinStrategy> copy = List.of(JoinStrategy.COPY_LEFT);
        List<JoinStrategy> shuffle = List.of(JoinStrategy.REDISTRIBUTE);
        var ran = job("1", DatasetJob.Status.SUCCEEDED, 0, 0);
        assertEquals(new SqlQueries.Run(SqlStudio.Joins.AUTO, 5, copy, false, 0, 0), measured(copy, ran));
        var unmeasured = job("1", DatasetJob.Status.SUCCEEDED, 10, -1);
        assertEquals(new SqlQueries.Run(SqlStudio.Joins.AUTO, 5, copy, false, -1, -1), measured(copy, unmeasured));
        // Without any record, only a plan without a copy says what ran.
        assertEquals(new SqlQueries.Run(SqlStudio.Joins.AUTO, 5, null, false, -1, -1), measured(copy));
        assertEquals(new SqlQueries.Run(SqlStudio.Joins.AUTO, 5, shuffle, false, -1, -1), measured(shuffle));

        var again = job("2~1", DatasetJob.Status.SUCCEEDED, 10, 20);
        var givenUp = job("1", DatasetJob.Status.FAILED, 100, -1);
        assertEquals(
                new SqlQueries.Run(SqlStudio.Joins.AUTO, 5, shuffle, true, 130, 65), measured(copy, again, givenUp));
        assertEquals(new SqlQueries.Run(SqlStudio.Joins.AUTO, 5, shuffle, true, -1, -1), measured(copy, again));
    }

    private static SqlQueries.Run measured(List<JoinStrategy> planned, DatasetDiagnostics... attempts) {
        return SqlQueries.measured("1", SqlStudio.Joins.AUTO, planned, 5, List.of(attempts));
    }

    /** A job of one stage for each of {@code written}, that received half of it; -1 for a stage not measured. */
    private static DatasetDiagnostics job(String id, DatasetJob.Status status, long... written) {
        List<DatasetJob.Stage> stages = new java.util.ArrayList<>();
        Map<Integer, DatasetDiagnostics.Stage> details = new HashMap<>();
        for (int i = 0; i < written.length; i++) {
            stages.add(new DatasetJob.Stage(i, "", 1, 1, 1, Map.of()));
            long received = written[i] < 0 ? -1 : written[i] / 2;
            details.put(i, new DatasetDiagnostics.Stage(List.of(), "", written[i], written[i], received, 0, List.of()));
        }
        return new DatasetDiagnostics(
                new DatasetJob(id, "a", "a", status, Instant.EPOCH, Instant.EPOCH, stages, null), details);
    }

    @Test
    void thePageComparesTheChoices() throws Exception {
        orders(2);
        String choose =
                "(() => { if (window.chosen !== '%s') { window.chosen = '%1$s'; const s = document.querySelector('#sql-joins');"
                        + " Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, 'value').set.call(s, '%1$s');"
                        + " s.dispatchEvent(new Event('change', { bubbles: true })); return false; }"
                        + " if (window.sent !== '%1$s') { window.sent = '%1$s'; document.querySelector('#sql-run').click(); return false; }"
                        + " const r = [...document.querySelectorAll('.sql-runs tbody tr')], t = document.querySelector('.sql-runs')?.innerText ?? '';"
                        + " return r.length === %d && t.includes('%s') && !t.includes('non mesuré')"
                        + " && document.querySelectorAll('.sql-rows tbody tr').length === 50; })()";
        try (var web = page()) {
            assertEquals(
                    400,
                    post(web, SqlStudio.EXPLAIN, "sql=SELECT+ville+FROM+ventes&joins=x", web.token())
                            .statusCode());
            browse(
                    web,
                    "joins",
                    List.of(
                            "#sql",
                            "(() => { const e = window.monaco?.editor.getEditors()[0]; if (!e) return false; e.setValue('"
                                    + ORDERS + "'); return true; })()",
                            "",
                            choose.formatted("AUTO", 1, "Utilisé : copier b sur chaque membre"),
                            "",
                            choose.formatted("REDISTRIBUTE", 2, "Utilisé : redistribuer les deux côtés"),
                            "",
                            choose.formatted("COPY", 3, "copier la petite table (ce résultat)")));
        } finally {
            forgetOrders();
        }
    }

    // --- maps ---------------------------------------------------------------------------------

    private static final SqlSchema CLIENTS = SqlSchema.of(
            new SqlColumn("nom", SqlType.VARCHAR),
            new SqlColumn("ville", SqlType.VARCHAR),
            new SqlColumn("plafond", SqlType.decimal(10, 2)));

    private static void clients(String map) {
        List<String> columns = List.of("nom", "ville", "plafond");
        node.<Integer, Row>memberMap(map).put(1, Row.of(columns, "Ada", "Paris", new BigDecimal("100.50")));
        node.<Integer, Row>memberMap(map).put(2, Row.of(columns, "Blaise", "Lyon", null));
        SqlMaps.of(node).declare(map, CLIENTS);
    }

    private static void forget(String map) {
        SqlMaps.of(node).remove(map);
        node.memberMap(map).clear();
    }

    @Test
    void aDeclaredMapIsATable() throws Exception {
        clients("clients");
        try (var studio = studio()) {
            assertTrue(
                    studio.tables()
                            .toString()
                            .contains(
                                    "{\"name\":\"clients\",\"path\":\"map:clients\",\"kind\":\"map\"}],\"complete\":true}"),
                    studio.tables().toString());
            assertEquals(
                    "{\"path\":\"map:clients\",\"kind\":\"map\",\"columns\":[{\"name\":\"nom\",\"type\":\"VARCHAR\"},"
                            + "{\"name\":\"ville\",\"type\":\"VARCHAR\"},{\"name\":\"plafond\",\"type\":\"DECIMAL(10, 2)\"}],"
                            + "\"rows\":2}",
                    studio.table("map:clients").toString());
            for (String name : List.of("CLIENTS", "\"map:clients\"")) {
                String state = run(studio, "SELECT nom, plafond FROM " + name + " WHERE plafond IS NULL");
                assertTrue(state.contains("\"rows\":[[\"Blaise\",null]]"), state);
            }
            String joined = run(
                    studio,
                    "SELECT c.nom, SUM(v.montant) AS total FROM clients c JOIN ventes v ON v.ville = c.ville"
                            + " WHERE c.plafond > 100 GROUP BY c.nom");
            assertTrue(joined.contains("\"rows\":[[\"Ada\",\"20.00\"]]"), joined);
        } finally {
            forget("clients");
        }
    }

    @Test
    void aMapNotDeclaredOrThatDoesNotMatchIsExplained() throws Exception {
        clients("ventes");
        clients("autres");
        node.<Integer, Row>memberMap("autres").put(3, Row.of(List.of("nom", "ville"), 12, "Lille"));
        node.<Integer, String>memberMap("textes").put(1, "valeur-secrete");
        SqlMaps.of(node).declare("textes", CLIENTS);
        try (var studio = studio()) {
            for (String[] refused : new String[][] {
                {"SELECT nom FROM ventes", "write \\\"legio:/data/ventes\\\" or \\\"map:ventes\\\""},
                {"SELECT nom FROM \"map:absente\"", "map 'absente' are not declared"},
                {"SELECT nom FROM autres", "Column 'nom' of table autres is declared VARCHAR"},
                {"SELECT plafond FROM autres", "has no column 'plafond'"},
                {"SELECT nom FROM textes", "The map of table textes holds a java.lang.String"},
            }) {
                String state = run(studio, refused[0]);
                assertTrue(
                        state.contains("\"state\":\"failed\"") && state.contains(refused[1]),
                        refused[0] + ": " + state);
                assertFalse(state.contains("secrete"), state);
            }
            assertThrows(NoSuchFileException.class, () -> studio.table("map:absente"));
            String state = run(studio, "SELECT nom FROM \"map:ventes\" WHERE ville = 'Lyon'");
            assertTrue(state.contains("[[\"Blaise\"]]"), state);
        } finally {
            for (String map : List.of("ventes", "autres", "textes")) forget(map);
        }
    }

    @Test
    void thePageListsAndCompletesAMap() throws Exception {
        clients("clients");
        String editor = "window.monaco?.editor.getEditors()[0]";
        try (var web = page()) {
            browse(
                    web,
                    "map",
                    List.of(
                            "#sql",
                            "(() => { const d = [...document.querySelectorAll('.sql-tables details')].find(d => d.title === 'map:clients');"
                                    + " if (!d || !" + editor + ") return false; d.open = true;"
                                    + " return d.innerText.includes('DECIMAL(10, 2)') && d.innerText.includes('Map, 2 lignes'); })()",
                            "",
                            "(() => { if (!window.asked) { window.asked = true;"
                                    + " [...document.querySelectorAll('.sql-tables details[open] button')].at(-1).click();"
                                    + " document.querySelector('#sql-run').click(); }"
                                    + " return " + editor
                                    + ".getValue({ lineEnding: '\\n' }) === 'SELECT *\\nFROM clients'"
                                    + " && document.querySelectorAll('#sql-result tbody tr').length === 2; })()",
                            "",
                            "(() => { const e = " + editor
                                    + "; if (!window.completed) { window.completed = true; e.focus();"
                                    + " e.setValue('SELECT  FROM clients'); e.setPosition({ lineNumber: 1, column: 8 });"
                                    + " e.trigger('test', 'editor.action.triggerSuggest', {}); return false; }"
                                    + " return [...document.querySelectorAll('.suggest-widget.visible .monaco-list-row .label-name')]"
                                    + ".some(n => n.textContent === 'plafond'); })()"));
        } finally {
            forget("clients");
        }
    }

    // --- databases ----------------------------------------------------------------------------

    private static final String H2 = "jdbc:h2:mem:sql-studio-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";

    /** The tables of a database that has some, and one that cannot be reached. */
    private JdbcTables databases() throws Exception {
        try (var connection = java.sql.DriverManager.getConnection(H2);
                var statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE IF NOT EXISTS clients (id BIGINT PRIMARY KEY, nom VARCHAR(20), ville VARCHAR(20),"
                            + " plafond DECIMAL(10, 2), depuis DATE, vu TIMESTAMP)");
            statement.execute("MERGE INTO clients VALUES (1, 'Ada', 'Paris', 100.50, DATE '2024-02-29', NULL),"
                    + " (2, 'Blaise', 'Lyon', NULL, NULL, NULL)");
            statement.execute("CREATE VIEW IF NOT EXISTS ventes AS SELECT * FROM clients");
            statement.execute(
                    "CREATE VIEW IF NOT EXISTS lente AS SELECT COUNT(*) AS n FROM SYSTEM_RANGE(1, 1000000000000) WHERE MOD(x, 7) = 8");
        }
        return JdbcTables.read(Files.writeString(
                dir.resolve("databases.properties"),
                "database.boutique.url=" + H2
                        + "\ndatabase.fermee.url=jdbc:h2:mem:x\ndatabase.fermee.user=lecteur"
                        + "\ndatabase.fermee.password-variable=LEGIO_ABSENT_PASSWORD"
                        + "\ndatabase.inconnue.url=jdbc:nulle-part://hote-secret/x\n"));
    }

    @Test
    void aDatabaseTableJoinsAParquetFile() throws Exception {
        try (var studio = new SqlQueries(node, databases())) {
            String tables = studio.tables().toString();
            assertTrue(
                    tables.contains(
                            "{\"name\":\"CLIENTS\",\"path\":\"jdbc:boutique.PUBLIC.CLIENTS\",\"kind\":\"jdbc\",\"database\":\"boutique\"}"),
                    tables);
            assertFalse(tables.contains("INFORMATION_SCHEMA"), tables);
            assertTrue(tables.contains("Environment variable LEGIO_ABSENT_PASSWORD is not set"), tables);
            assertTrue(tables.contains("inconnue: the console has no JDBC driver"), tables);
            String columns = studio.table("jdbc:boutique.PUBLIC.CLIENTS").toString();
            assertEquals(
                    "{\"path\":\"jdbc:boutique.PUBLIC.CLIENTS\",\"kind\":\"jdbc\",\"columns\":[{\"name\":\"ID\",\"type\":\"BIGINT\"},"
                            + "{\"name\":\"NOM\",\"type\":\"VARCHAR\"},{\"name\":\"VILLE\",\"type\":\"VARCHAR\"},"
                            + "{\"name\":\"PLAFOND\",\"type\":\"DECIMAL(10, 2)\"},{\"name\":\"DEPUIS\",\"type\":\"DATE\"},"
                            + "{\"name\":\"VU\",\"unsupported\":\"TIMESTAMP\"}],\"database\":\"boutique\"}",
                    columns);
            String all = run(studio, "SELECT * FROM clients WHERE plafond > 100");
            assertTrue(all.contains("\"rows\":[[\"1\",\"Ada\",\"Paris\",\"100.50\",\"2024-02-29\"]]"), all);
            assertTrue(all.contains("\"ignored\":[\"VU (TIMESTAMP)\"]"), all);
            String joined = run(
                    studio,
                    "SELECT c.nom, SUM(v.montant) AS total FROM \"jdbc:boutique.PUBLIC.CLIENTS\" c JOIN \"legio:/data/ventes\" v"
                            + " ON v.ville = c.ville GROUP BY c.nom HAVING SUM(v.montant) > 10");
            assertTrue(joined.contains("\"rows\":[[\"Ada\",\"20.00\"]]"), joined);
        }
    }

    @Test
    void aDatabaseThatCannotBeReadIsExplained() throws Exception {
        try (var studio = new SqlQueries(node, databases())) {
            for (String[] refused : new String[][] {
                {"SELECT * FROM ventes", "\\\"jdbc:boutique.PUBLIC.VENTES\\\""},
                {"SELECT * FROM absente", "Table absente not found. Cannot ask database"},
                {
                    "SELECT * FROM \"jdbc:postgresql://hote-secret/x?password=y\"",
                    "No database of the settings has this table"
                },
            }) {
                String state = run(studio, refused[0]);
                assertTrue(
                        state.contains("\"state\":\"failed\"") && state.contains(refused[1]),
                        refused[0] + ": " + state);
                assertFalse(state.contains("hote-secret"), state);
            }
            assertThrows(NoSuchFileException.class, () -> studio.table("jdbc:absente"));
            for (Exception failure : List.of(
                    new RuntimeException(new java.sql.SQLException("No suitable driver found for jdbc:x")),
                    // As another member's failure comes back.
                    new RuntimeException("Task failed: java.sql.SQLException: No suitable driver found for jdbc:x"))) {
                assertTrue(SqlQueries.message(failure).startsWith("A member of the cluster has no JDBC driver"));
            }
        }
    }

    @Test
    void aCancelledQueryFreesTheDatabase() throws Exception {
        String open = "SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS WHERE SESSION_ID <> SESSION_ID()";
        // Planning the query opens sessions too, before any member reads the table.
        String reading = open + " AND EXECUTING_STATEMENT LIKE 'SELECT \"N\" FROM%'";
        try (var studio = new SqlQueries(node, databases())) {
            for (boolean cancelled : new boolean[] {true, false}) {
                // Trigger the timeout only once H2 is actually reading, even on a busy machine.
                var timeout = new java.util.concurrent.CompletableFuture<Runnable>();
                try (var late = new SqlQueries(node, databases(), ParquetTables.MAX_LOOKUPS, timeout::complete, 1)) {
                    var used = cancelled ? studio : late;
                    used.run("SELECT n FROM lente", SqlStudio.Joins.AUTO);
                    awaitSessions(reading, 1);
                    if (cancelled) used.cancel(field(used.state().toString(), "id"));
                    else timeout.get(5, java.util.concurrent.TimeUnit.SECONDS).run();
                    String state = ended(used);
                    assertTrue(state.contains(cancelled ? "\"cancelled\"" : "\"timeout\""), state);
                    awaitSessions(open, 0);
                }
            }
            assertTrue(run(studio, "SELECT nom FROM clients WHERE id = 2").contains("[[\"Blaise\"]]"));
        }
    }

    private static void awaitSessions(String count, int expected) throws Exception {
        long deadline = System.nanoTime() + 20_000_000_000L;
        try (var connection = java.sql.DriverManager.getConnection(H2);
                var statement = connection.createStatement()) {
            while (true) {
                try (var rows = statement.executeQuery(count)) {
                    rows.next();
                    if (rows.getInt(1) == expected) return;
                    assertTrue(System.nanoTime() < deadline, "sessions: " + rows.getInt(1));
                }
                Thread.sleep(20);
            }
        }
    }

    @Test
    void thePageShowsADatabaseTable() throws Exception {
        try (var web = WebConsole.start(
                node,
                new InetSocketAddress("127.0.0.1", 0),
                () -> {},
                null,
                io.fginc.legio.reports.WebTheme.DEFAULT,
                databases())) {
            browse(
                    web,
                    "jdbc",
                    List.of(
                            "#sql",
                            "(() => { const d = [...document.querySelectorAll('.sql-tables details')].find(d => d.title === 'jdbc:boutique.PUBLIC.CLIENTS');"
                                    + " if (!d || !window.monaco?.editor.getEditors()[0]) return false; d.open = true;"
                                    + " return d.innerText.includes('TIMESTAMP, non pris en charge')"
                                    + " && d.innerText.includes('Table de la base boutique'); })()",
                            "",
                            "(() => { if (!window.asked) { window.asked = true;"
                                    + " [...document.querySelectorAll('.sql-tables details[open] button')].at(-1).click();"
                                    + " document.querySelector('#sql-run').click(); }"
                                    + " return document.querySelectorAll('#sql-result tbody tr').length === 2; })()"));
        }
    }

    // --- URLs ---------------------------------------------------------------------------------

    @Test
    void aQueryReadsAFileAtAUrl() throws Exception {
        String name = LegioFiles.on(node, "data").list("ventes").stream()
                .filter(f -> f.endsWith(".parquet"))
                .findFirst()
                .orElseThrow();
        byte[] parquet =
                LegioFiles.on(node, "data").newInputStream("ventes/" + name).readAllBytes();
        var sent = new java.util.concurrent.atomic.AtomicInteger();
        var waiting = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var server = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", ex -> {
            String path = ex.getRequestURI().getPath();
            if (path.equals("/slow")) {
                waiting.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            boolean known = "\"v1\"".equals(ex.getRequestHeaders().getFirst("If-None-Match"));
            ex.getResponseHeaders().set("ETag", "\"v1\"");
            byte[] body = path.equals("/text") ? new byte[100] : parquet;
            int status = path.equals("/none") ? 404 : known ? 304 : 200;
            ex.sendResponseHeaders(status, status == 200 ? body.length : -1);
            if (status == 200) {
                sent.incrementAndGet();
                ex.getResponseBody().write(body);
            }
            ex.close();
        });
        server.start();
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var studio = studio()) {
            String query = "SELECT COUNT(*) AS n FROM \"" + url + "/v.parquet?key=secret\"";
            for (int i = 0; i < 2; i++) {
                String state = run(studio, query);
                assertTrue(state.contains("\"rows\":[[\"1\"]]"), state);
            }
            assertEquals(1, sent.get(), "the copy is used again");
            assertFalse(studio.tables().toString().contains(SqlDownloads.TREE), "a copy is not a table");
            for (String[] refused : new String[][] {
                {"/none?key=secret", "127.0.0.1 answered 404"}, {"/text?key=secret", "not readable as Parquet"}
            }) {
                String state = run(studio, "SELECT * FROM \"" + url + refused[0] + "\"");
                assertTrue(state.contains(refused[1]) && !state.contains("secret"), state);
            }
            String id = studio.run("SELECT * FROM \"" + url + "/slow\"", SqlStudio.Joins.AUTO)
                    .toString()
                    .split("\"")[3];
            waiting.await();
            assertThrows(
                    IllegalStateException.class, () -> studio.run("SELECT 1 AS x FROM ventes", SqlStudio.Joins.AUTO));
            assertTrue(studio.cancel(id).toString().contains("\"state\":\"cancelled\""));
            assertTrue(run(studio, TOTALS.replace("#", "ventes")).endsWith(PARIS), "the next query runs");
        } finally {
            release.countDown();
            server.stop(0);
        }
        assertEquals(List.of(), LegioFiles.on(node, SqlDownloads.TREE).list(""), "the copies go with the page");
        try (var studio = studio()) {
            assertTrue(
                    run(studio, "SELECT * FROM \"http://127.0.0.1:1/x\"").contains("Cannot download from 127.0.0.1"));
        }
    }

    /** SQL Studio plans on the console. The optional JDBC service also plans on the server. */
    @Test
    void aServerCanRunTheQueries() {
        String server = System.getProperty("legio.console.test.server-classpath");
        List<String> names = java.util.Arrays.stream(server.split(File.pathSeparator))
                .map(entry -> Path.of(entry).getFileName().toString())
                .toList();
        for (String module :
                List.of("legio-sql", "legio-dataset-parquet", "legio-jdbc-server", "avatica-core", "calcite-core")) {
            assertTrue(names.stream().anyMatch(name -> name.startsWith(module)), names::toString);
        }
    }

    @Test
    void theRoutesNeedTheSessionAndAnExistingTable() throws Exception {
        try (var web = page()) {
            assertEquals(401, get(web, SqlStudio.TABLES, null).statusCode());
            assertEquals(
                    401, get(web, SqlStudio.TABLE + "?path=data/ventes", null).statusCode());
            assertEquals(200, get(web, SqlStudio.TABLES, web.token()).statusCode());
            assertEquals(200, get(web, "/ui/studio/sql-studio.js", web.token()).statusCode());
            assertEquals(404, get(web, "/ui/studio/absent.js", web.token()).statusCode());
            assertEquals(404, get(web, "/ui/studio/../console.js", web.token()).statusCode());
            assertEquals(
                    200,
                    get(web, SqlStudio.TABLE + "?path=data/ventes", web.token()).statusCode());
            assertEquals(
                    404, get(web, SqlStudio.TABLE + "?path=absent", web.token()).statusCode());
            assertEquals(
                    400,
                    get(web, SqlStudio.TABLE + "?path=data/../x", web.token()).statusCode());
            assertEquals(
                    400,
                    get(web, SqlStudio.TABLE + "?path=data/casse", web.token()).statusCode());
            assertEquals(405, get(web, SqlStudio.EXPLAIN, web.token()).statusCode());
            assertEquals(200, get(web, SqlStudio.RUN, web.token()).statusCode());
        }
    }

    @Test
    void withoutTheSessionNothingIsPlannedRunOrCancelled() throws Exception {
        try (var web = page()) {
            for (String token : new String[] {null, "wrong"}) {
                for (String path : List.of(SqlStudio.EXPLAIN, SqlStudio.RUN, SqlStudio.CANCEL)) {
                    var refused = post(web, path, "sql=SELECT+ville+FROM+ventes&id=x", token);
                    assertEquals(401, refused.statusCode(), path);
                    assertFalse(refused.body().contains("ville"), refused.body());
                }
            }
            assertEquals(
                    "{\"state\":\"none\"}", get(web, SqlStudio.RUN, web.token()).body());
        }
    }

    /** Each console is a member: its queries belong to it. */
    @Test
    void anotherConsoleNeitherReadsNorCancelsAQuery() throws Exception {
        ParquetSchema same = ParquetSchema.of(
                ParquetSchema.required("k", ParquetType.INT32), ParquetSchema.required("t", ParquetType.STRING));
        Datasets.on(node)
                .range(0, 8_000, 1)
                .map(i -> Row.of(same.names(), 1, "x"))
                .write(ParquetSink.to(location("many/pairs"), same));
        try (var other = LegioNode.start(LegioConfig.builder()
                        .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                        .clusterName(CLUSTER)
                        .port(TestPorts.free(1)[0])
                        .publicAddress("127.0.0.1")
                        .seeds("127.0.0.1:" + node.localMember().port())
                        .persistIdentity(false)
                        .multicast(false)
                        .liteMember(true)
                        .banner(false)
                        .build());
                var mine = page();
                var theirs = WebConsole.start(other, new InetSocketAddress("127.0.0.1", 0), () -> {})) {
            String sql = "SELECT COUNT(*) AS n FROM pairs a JOIN pairs b ON a.k = b.k WHERE a.t <> 'mot-secret'";
            String form = "sql=" + java.net.URLEncoder.encode(sql, java.nio.charset.StandardCharsets.UTF_8);
            assertEquals(200, post(mine, SqlStudio.RUN, form, mine.token()).statusCode());
            String state = get(mine, SqlStudio.RUN, mine.token()).body();
            long deadline = System.nanoTime() + 60_000_000_000L;
            while (!state.contains("\"job\"")) {
                assertTrue(state.contains("\"running\"") && System.nanoTime() < deadline, state);
                Thread.sleep(20);
                state = get(mine, SqlStudio.RUN, mine.token()).body();
            }
            String id = field(state, "id");
            String job = field(state, "job");

            // The session of one console opens nothing on the other.
            assertEquals(401, get(theirs, SqlStudio.RUN, mine.token()).statusCode());
            assertEquals(
                    "{\"state\":\"none\"}",
                    get(theirs, SqlStudio.RUN, theirs.token()).body());
            assertEquals(
                    "{\"state\":\"none\"}",
                    post(theirs, SqlStudio.CANCEL, "id=" + id, theirs.token()).body());
            var result = get(theirs, "/api/datasets/result?id=" + job, theirs.token());
            assertTrue(
                    result.statusCode() == 403 || result.body().contains("NOT_RETAINED"),
                    result.statusCode() + result.body());
            // The job is listed by every member, without the values the query holds.
            for (LegioNode member : List.of(node, other)) {
                String jobs = io.fginc.legio.reports.DatasetReports.renderDiagnostics(
                        io.fginc.legio.reports.DatasetReports.diagnostics(member, job), true);
                assertTrue(jobs.contains(job), jobs);
                assertFalse(jobs.contains("mot-secret"), jobs);
            }

            state = get(mine, SqlStudio.RUN, mine.token()).body();
            assertTrue(state.contains("\"state\":\"running\""), state);
            state = post(mine, SqlStudio.CANCEL, "id=" + id, mine.token()).body();
            assertTrue(state.contains("\"state\":\"cancelled\""), state);
        } finally {
            for (String file : LegioFiles.on(node, "many").list("pairs"))
                LegioFiles.on(node, "many").delete("pairs/" + file);
        }
    }

    /** A console started again at the same address does not know the page: it says so, and the query stays. */
    @Test
    void aPageWhoseConsoleRestartedSaysTheSessionExpired() throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        String editor = "window.monaco?.editor.getEditors()[0]";
        String told = "document.querySelector('#sql-result').innerText.includes('Session expirée')"
                + " && !document.querySelector('#sql-run').disabled && " + editor
                + ".getValue() === 'SELECT ville FROM ventes'";
        var first = page();
        int port = URI.create(first.url()).getPort();
        try (var browser = HeadlessBrowser.start(executable.get(), Files.createTempDirectory(dir, "profile"))) {
            browser.navigate(first.url());
            browser.await("location.search === '' && document.readyState === 'complete'", "true"::equals);
            browser.navigate("about:blank");
            browser.navigate(first.url().replaceFirst("\\?token=.*", "") + "#sql");
            browser.await(
                    "(() => { const e = " + editor
                            + "; if (!e) return false; e.setValue('SELECT ville FROM ventes'); return true; })()",
                    "true"::equals);
            first.close();
            try (var second = WebConsole.start(node, new InetSocketAddress("127.0.0.1", port), () -> {})) {
                for (String button : List.of("#sql-run", "#sql-explain")) {
                    browser.await(
                            "(() => { document.querySelector('" + button + "').click(); return true; })()",
                            "true"::equals);
                    browser.await(told, "true"::equals);
                    shoot(browser, "expired" + button.replace('#', '-'));
                }
                assertEquals(
                        "{\"state\":\"none\"}",
                        get(second, SqlStudio.RUN, second.token()).body());
            }
        } finally {
            first.close();
        }
    }

    private static String field(String json, String name) {
        var value =
                java.util.regex.Pattern.compile("\"" + name + "\":\"([^\"]+)\"").matcher(json);
        assertTrue(value.find(), json);
        return value.group(1);
    }

    @Test
    void thePageRunsQueriesAndLoadsAFile() throws Exception {
        String rows =
                "[...document.querySelectorAll('#sql-result tbody tr')].map(r => r.innerText.trim().split(/\\s+/).join(' ')).join()";
        try (var web = page()) {
            browse(
                    web,
                    "on",
                    List.of(
                            "#sql",
                            "document.querySelectorAll('.sql-tables details').length >= 3",
                            "",
                            "(() => { const d = [...document.querySelectorAll('.sql-tables details')].find(d => d.innerText.includes('types'));"
                                    + " d.open = true; return d.innerText.includes('<b>vrai</b>') && d.innerText.includes('non pris en charge'); })()",
                            "",
                            "(() => { const s = window.monaco?.editor.getEditors()[0]; if (!s) return false; if (!s.getValue()) { s.setValue('"
                                    + TOTALS.replace("#", "ventes")
                                    + "'); document.querySelector('#sql-run').click(); } return "
                                    + rows
                                    + " === 'Paris 2 20.00'; })()",
                            "",
                            "(() => { const r = document.querySelector('#sql-result ol'); if (!r) document.querySelector('#sql-explain').click();"
                                    + " return r?.children.length === 4 && r.innerText.includes('SUM(montant) >= 10')"
                                    + " && document.querySelector('#sql-result pre').textContent.includes('parquet'); })()",
                            "",
                            "(() => { const f = document.querySelector('#sql-file'); if (!window.sent) { window.sent = true;"
                                    + " const bytes = Uint8Array.from(atob('" + base64() + "'), c => c.charCodeAt(0));"
                                    + " const t = new DataTransfer(); t.items.add(new File([bytes], 'mes ventes.parquet')); f.files = t.files;"
                                    + " f.dispatchEvent(new Event('change', { bubbles: true })); }"
                                    + " return monaco.editor.getEditors()[0].getValue({ lineEnding: '\\n' }) === 'SELECT *\\nFROM \"mes ventes\"'; })()",
                            "",
                            "(() => { if (!window.ran) { window.ran = true; document.querySelector('#sql-run').click(); } return "
                                    + "document.querySelectorAll('#sql-result tbody tr').length === 1; })()",
                            "#sql",
                            "document.querySelectorAll('#sql-result tbody tr').length === 1 && !!window.monaco?.editor.getEditors().length",
                            "",
                            "(() => { if (!window.all) { window.all = true; monaco.editor.getEditors()[0].setValue('SELECT * FROM types');"
                                    + " document.querySelector('#sql-run').click(); } return "
                                    + "document.querySelector('#sql-result').innerText.includes('octets (BINARY)'); })()",
                            "",
                            "(() => { if (!window.none) { window.none = true; monaco.editor.getEditors()[0].setValue('SELECT ville, montant FROM ventes WHERE montant > 100');"
                                    + " document.querySelector('#sql-run').click(); } const r = document.querySelector('#sql-result').innerText;"
                                    + " return r.includes('0 ligne') && r.includes('DECIMAL(12, 2)'); })()",
                            "",
                            "(() => { if (!window.join) { window.join = true; monaco.editor.getEditors()[0].setValue("
                                    + "'SELECT a.ville, COUNT(*) AS nb FROM ventes a LEFT JOIN ventes b ON a.ville = b.ville AND a.montant < b.montant WHERE a.montant > 1 AND (a.montant < 5 OR a.montant > 6) GROUP BY a.ville');"
                                    + " document.querySelector('#sql-explain').click(); } const r = document.querySelector('#sql-result ol');"
                                    + " return !!r?.innerText.includes('Joindre a avec b') && !r.innerText.includes('étape') && r.children[0].querySelectorAll('code').length === 3; })()",
                            "#files/tables/mes%20ventes",
                            "(() => { document.querySelector('#query-file') || document.querySelector('button.name')?.click();"
                                    + " return !!document.querySelector('#query-file'); })()",
                            "",
                            "(() => { document.querySelector('#query-file')?.click(); return !!window.monaco?.editor.getEditors()[0]?.getValue().includes("
                                    + "'/tables/mes ventes/mes ventes.parquet'); })()"));
        }
        LegioFiles.on(node, "demo").delete("tables/mes ventes/mes ventes.parquet");
    }

    @Test
    void theEditorColorsCompletesAndShowsTheError() throws Exception {
        String editor = "window.monaco?.editor.getEditors()[0]";
        // Writes the query and asks what can follow, once; then the names suggested.
        String suggested = "(() => { const e = " + editor + "; if (!e) return false; const q = '%s';"
                + " if (window.asked !== q) { window.asked = q; e.focus(); e.setValue(q); e.setPosition({ lineNumber: 1, column: %d });"
                + " e.trigger('test', 'editor.action.triggerSuggest', {}); return false; }"
                + " const names = [...document.querySelectorAll('.suggest-widget.visible .monaco-list-row .label-name')].map(n => n.textContent);"
                + " return %s; })()";
        try (var web = page()) {
            browse(
                    web,
                    "editor",
                    List.of(
                            "#sql",
                            "document.querySelectorAll('.sql-tables details').length >= 3 && !!" + editor,
                            "",
                            suggested.formatted(
                                    "SELECT  FROM ventes v", 8, "names.includes('montant') && names.includes('ville')"),
                            "",
                            suggested.formatted(
                                    "SELECT v. FROM ventes v", 10, "names.length === 2 && names.includes('montant')"),
                            "",
                            suggested.formatted(
                                    "SELECT 1 AS x FROM ", 20, "names.length >= 3 && names.includes('ventes')"),
                            "",
                            // Accepting a name between the two quotes the editor writes gives one quoted name.
                            suggested.formatted("SELECT 1 AS x FROM \"typ\"", 24, "names.join() === 'types'"),
                            "",
                            "(() => { const e = " + editor + "; if (!window.accepted) { window.accepted = true;"
                                    + " e.trigger('test', 'acceptSelectedSuggestion', {}); }"
                                    + " return e.getValue() === 'SELECT 1 AS x FROM \"types\"'; })()",
                            "",
                            "(() => { const e = " + editor + "; if (!window.wrong) { window.wrong = true;"
                                    + " e.setValue(`\\n-- total\\nSELECT vile, 12 AS n FROM ventes WHERE ville = 'Paris'`);"
                                    + " document.querySelector('#sql-run').click(); }"
                                    + " const m = monaco.editor.getModelMarkers({ owner: 'legio' })[0];"
                                    + " return m?.startLineNumber === 3 && m.startColumn === 8 && m.endColumn === 12"
                                    + " && m.message.includes('Colonne') && m.message.includes('introuvable')"
                                    + " && document.querySelector('.sql-problem p')?.textContent === m.message"
                                    + " && document.querySelector('.sql-problem button')?.textContent.includes('ligne 3, colonne 8')"
                                    + " && document.querySelector('.sql-problem details')?.open === false"
                                    + " && new Set([...document.querySelectorAll('.view-line span span')].map(s => getComputedStyle(s).color)).size >= 5; })()",
                            "",
                            "(() => { if (!window.dark) { window.dark = document.documentElement.dataset.theme; document.querySelector('#theme').click(); }"
                                    + " const wanted = document.documentElement.dataset.theme === 'dark' ? 'rgb(24, 29, 37)' : 'rgb(255, 255, 255)';"
                                    + " return document.documentElement.dataset.theme !== window.dark"
                                    + " && getComputedStyle(document.querySelector('.monaco-editor-background')).backgroundColor === wanted; })()",
                            "",
                            "(() => { const e = " + editor
                                    + "; if (!window.found) { window.found = true; e.focus(); e.getAction('actions.find').run(); }"
                                    + " const w = document.querySelector('.find-widget.visible');"
                                    + " return w?.getBoundingClientRect().top >= document.querySelector('.sql-editor').getBoundingClientRect().top"
                                    + " && w.querySelector('textarea')?.getAttribute('aria-label') === 'Rechercher'; })()"));
        }
    }

    private static String base64() throws Exception {
        String name = LegioFiles.on(node, "data").list("ventes").stream()
                .filter(f -> f.endsWith(".parquet"))
                .findFirst()
                .orElseThrow();
        try (var in = LegioFiles.on(node, "data").newInputStream("ventes/" + name)) {
            return java.util.Base64.getEncoder().encodeToString(in.readAllBytes());
        }
    }

    private static WebConsole page() throws Exception {
        return WebConsole.start(node, new InetSocketAddress("127.0.0.1", 0), () -> {});
    }

    private static HttpResponse<String> get(WebConsole web, String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(web.url()).resolve(path));
        if (token != null) request.header(WebConsole.TOKEN_HEADER, token);
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private static HttpResponse<String> post(WebConsole web, String path, String form, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(web.url()).resolve(path))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form));
        if (token != null) request.header(WebConsole.TOKEN_HEADER, token);
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    /** Opens each view, or stays on it when empty, and awaits its expression, in one session: the console's link works once. */
    private void browse(WebConsole web, String shot, List<String> viewsAndExpected) throws Exception {
        var executable = HeadlessBrowser.find();
        Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
        try (var browser = HeadlessBrowser.start(executable.get(), Files.createTempDirectory(dir, "profile"))) {
            browser.navigate(web.url());
            String page = web.url().replaceFirst("\\?token=.*", "");
            for (int i = 0; i < viewsAndExpected.size(); i += 2) {
                if (!viewsAndExpected.get(i).isEmpty()) {
                    browser.navigate("about:blank");
                    browser.navigate(page + viewsAndExpected.get(i));
                }
                browser.await(viewsAndExpected.get(i + 1), "true"::equals);
                shoot(browser, shot + "-" + i / 2);
            }
        }
    }

    /** Keeps a picture of the page in the directory LEGIO_TEST_SCREENSHOTS names, if any. */
    private static void shoot(HeadlessBrowser browser, String name) throws Exception {
        String shots = System.getenv("LEGIO_TEST_SCREENSHOTS");
        if (shots == null) return;
        Files.write(Files.createDirectories(Path.of(shots)).resolve("sql-" + name + ".png"), browser.screenshot());
    }
}
