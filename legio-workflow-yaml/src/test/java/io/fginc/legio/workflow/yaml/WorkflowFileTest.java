package io.fginc.legio.workflow.yaml;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.workflow.WorkflowSource;
import io.fginc.legio.workflow.yaml.WorkflowFile.Parameter;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class WorkflowFileTest {
    static final String SALES = """
            format: 1
            workflow: ventes-${day}
            parameters:
              day: date
              seuil: { type: decimal, default: "100" }
            steps:
              ventes:
                type: CsvReader
                path: ventes/${day}.csv
                columns: { ville: string, montant: decimal, jour: date }
              grosses: { type: RowFilter, from: ventes, filter: "montant > ${seuil}" }
              par-ville:
                type: Aggregate
                from: grosses.filter_on
                groupBy: [ville]
                agg:
                  montant: sum
                  ventes: { column: montant, aggregate: count }
              sortie: { type: CsvWriter, from: par-ville, folder: "rapports/${day}" }
            """;
    private static final Map<String, String> DAY = Map.of("day", "2026-12-31");

    private static void check(String text) {
        WorkflowFile.parse(text).check(DAY);
    }

    @Test
    void readsAFile() {
        assertDoesNotThrow(() -> check(SALES));
        assertEquals(
                List.of(new Parameter("day", "date", null), new Parameter("seuil", "decimal", "100")),
                WorkflowFile.parse(SALES).parameters());
    }

    @Test
    void readsJson() {
        WorkflowFile.parse("""
                {"format": 1, "workflow": "copie", "steps": {
                  "a": {"type": "CsvReader", "path": "a.csv", "columns": {"x": "int"}},
                  "b": {"type": "CsvWriter", "from": "a", "folder": "b"}}}
                """).check(Map.of());
    }

    private static WorkflowSource source(String text, Map<String, String> values) {
        var file = WorkflowFile.parse(text);
        return file.source(file.compiled(values), values);
    }

    @Test
    void describesItsStepsAndTheirLines() {
        var source = source(SALES, DAY);
        assertEquals("ventes-${day}", source.name());
        assertEquals(SALES, source.text());
        assertEquals(
                List.of(
                        new WorkflowSource.Value("day", "2026-12-31", true),
                        new WorkflowSource.Value("seuil", "100", false)),
                source.values());
        var computed = List.of("par-ville");
        assertEquals(
                List.of(
                        new WorkflowSource.Step("ventes", "CsvReader", 7, 10, List.of(), computed),
                        new WorkflowSource.Step("grosses", "RowFilter", 11, 11, List.of("ventes"), computed),
                        new WorkflowSource.Step(
                                "par-ville", "Aggregate", 12, 18, List.of("grosses.filter_on"), computed),
                        new WorkflowSource.Step(
                                "sortie", "CsvWriter", 19, 19, List.of("par-ville"), List.of("sortie"))),
                source.steps());
    }

    /// A light step is computed with each step that reads it, and a frozen map by none.
    @Test
    void saysWhereEachStepIsComputed() {
        var source = source("""
                steps:
                  # Dans l'ordre du fichier, pas dans celui du calcul.
                  petites: { type: CsvWriter, from: tri.filter_off, folder: petites }

                  grosses:
                    type: MapWriter
                    from: tri.filter_on
                    map: grosses
                    key: ville

                  # La copie de la map.
                  ventes:
                    type: MapReader
                    map: ventes
                    columns:
                      ville: string
                      montant: decimal

                  tri:
                    type: RowFilter
                    from: ventes
                    filter: >
                      montant
                      > 100
                format: 1
                workflow: tri
                """, Map.of());
        assertEquals(
                List.of(
                        new WorkflowSource.Step(
                                "petites", "CsvWriter", 3, 3, List.of("tri.filter_off"), List.of("petites")),
                        new WorkflowSource.Step(
                                "grosses", "MapWriter", 5, 9, List.of("tri.filter_on"), List.of("grosses")),
                        new WorkflowSource.Step("ventes", "MapReader", 12, 17, List.of(), List.of()),
                        new WorkflowSource.Step(
                                "tri", "RowFilter", 19, 24, List.of("ventes"), List.of("grosses", "petites"))),
                source.steps());
    }

    /// Each line of the table changes one text of the file, and gives the line and the message expected.
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    format: 1             | format: 2            | 1  | unknown format '2'
                    workflow: ventes-     | workflow: été-       | 2  | invalid name 'été-2026-12-31'
                    day: date             | day: dat             | 4  | unknown type 'dat'
                    type: CsvReader       | type: CsvRaeder      | 8  | unknown type 'CsvRaeder': did you mean 'CsvReader'?
                    path: ventes/         | path: ../ventes/     | 9  | 'path' cannot contain '..'
                    path: ventes/         | path: /ventes/       | 9  | must start from the directory of the members
                    path: ventes/${day}   | path: ventes/${dayy}  | 9  | unknown parameter 'dayy': did you mean 'day'?
                    path: ventes/         | chemin: ventes/      | 7  | missing 'path'
                    montant: decimal,     | montant: euro,       | 10 | unknown type 'euro'
                    from: ventes,         | from: vente,         | 11 | unknown step 'vente': did you mean 'ventes'?
                    from: ventes, filter  | fitler               | 11 | missing 'from'
                    "montant > ${seuil}"  | montnat > 1          | 11 | unknown column 'montnat': did you mean 'montant'?
                    "montant > ${seuil}"  | ville in ('a', 'b')  | 11 | Put quotes around a value that holds a comma
                    grosses.filter_on     | grosses              | 14 | write grosses.filter_on or grosses.filter_off
                    grosses.filter_on     | grosses.filter_no    | 14 | has no output 'filter_no': did you mean 'filter_on'?
                    grosses.filter_on     | sortie               | 19 | the steps read each other in a loop: par-ville <- sortie <- par-ville
                    [ville]               | ville                | 15 | must be a list
                    [ville]               | [vile]               | 15 | did you mean 'ville'?
                    [ville]               | []                   | 15 | name at least one column
                    montant: sum          | montant: som         | 17 | unknown aggregate 'som'
                    montant: sum          | jour: sum            | 17 | 'sum' takes numbers, and 'jour' is a date
                    montant: sum          | ville: max           | 17 | two columns are named 'ville'
                    from: par-ville,      | from: par-ville, x: 1,   | 19 | unknown setting 'x'
                    from: par-ville,      | from: par-ville, header: oui,  | 19 | must be true or false
                    from: par-ville       | from: grosses.filter_off   | 12 | no writer uses its rows
                    """)
    void saysWhatToCorrect(String text, String wrong, int line, String expected) {
        assertTrue(SALES.contains(text), text);
        var refused = assertThrows(WorkflowFileException.class, () -> check(SALES.replace(text, wrong)));
        var problem = refused.problems().getFirst();
        assertTrue(problem.message().contains(expected), refused.getMessage());
        assertEquals(line, problem.line(), refused.getMessage());
    }

    /// Each line replaces the filter of [#SALES] by a step on its columns `ville`, `montant` and `jour`.
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    type: Select, columns: [vile]                      | unknown column 'vile': did you mean 'ville'?
                    type: Select, columns: [ville, ville]              | 'ville' is given twice
                    type: Select, columns: []                          | 'columns' is empty
                    type: Select                                       | missing 'columns'
                    type: Drop, columns: [ville, montant, jour]        | no column is left
                    type: Drop, columns: [villes]                      | did you mean 'ville'?
                    type: Rename, renames: { vile: v }                 | did you mean 'ville'?
                    type: Rename, renames: { ville: montant }          | two columns are named 'montant'
                    type: Rename, renames: { ville: " " }              | a column needs a name
                    type: Rename, renames: {}                          | 'renames' is empty
                    type: Rename, renames: { ville: }                  | missing 'ville'
                    type: Apply, columns: { ttc: montnat * 2 }         | in 'montnat * 2', unknown column 'montnat': did you mean 'montant'?
                    type: Apply, columns: { ttc: montant * 2, tva: ttc - montant } | 'ttc' is computed by this same step
                    type: Apply, columns: { ttc: "null" }              | null alone has no type
                    type: Apply, columns: { ttc: ville * 2 }           | '*' takes two numbers
                    type: Cast, columns: { jour: decimal }             | 'jour' is a date, which cannot become a decimal
                    type: Cast, columns: { jour: texte }               | unknown type 'texte'
                    type: Cast, columns: { montant: int }, nullOnFail: x | must be true or false
                    type: Fill, columns: { montant: rien }             | 'montant' is a decimal, and 'rien' is not
                    type: Fill, columns: { jour: "31/12/2026" }        | 'jour' is a date
                    type: Fill, columns: { montan: 0 }                 | did you mean 'montant'?
                    type: Check                                        | no rule: give at least one of notNull, unique, condition and rows
                    type: Check, notNull: [vile]                       | did you mean 'ville'?
                    type: Check, unique: []                            | 'unique' is empty
                    type: Check, condition: montnat > 0                | in 'montnat > 0', unknown column 'montnat': did you mean 'montant'?
                    type: Check, rows: 3                               | 'rows' must give bounds, such as { least: 1, most: 100 }
                    type: Check, rows: {}                              | 'rows' is empty: give 'least', 'most' or both
                    type: Check, rows: { least: 5, most: 4 }           | 'most' must be a whole number, at least 5
                    type: Check, rows: { least: -1 }                   | 'least' must be a whole number, at least 0
                    type: Check, rows: { least: 1, max: 4 }            | unknown setting 'max'
                    type: Distinct, keyColumns: []                     | 'keyColumns' is empty
                    type: Distinct, columns: [ville]                   | unknown setting 'columns'. Expected one of: keyColumns
                    """)
    void saysWhatToCorrectInTheColumns(String step, String expected) {
        String text = SALES.replace(
                        "type: RowFilter, from: ventes, filter: \"montant > ${seuil}\"", "from: ventes, " + step)
                .replace("grosses.filter_on", "grosses");
        var refused = assertThrows(WorkflowFileException.class, () -> check(text));
        var problem = refused.problems().getFirst();
        assertTrue(problem.message().contains(expected), refused.getMessage());
        assertEquals(11, problem.line(), refused.getMessage());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    folder: x, decimals: { montant: deux }  | 'montant' must be a whole number from 0 to 30
                    folder: x, decimals: { montant: 31 }    | 'montant' must be a whole number from 0 to 30
                    folder: x, decimals: { montan: 2 }      | did you mean 'montant'?
                    folder: x, decimals: { ville: 2 }       | 'ville' is a string, only a decimal takes a number of digits
                    folder: x, header: true                 | unknown setting 'header'
                    folder: ../x                            | cannot contain '..'
                    """)
    void saysWhatToCorrectInAParquetWriter(String settings, String expected) {
        var refused = assertThrows(WorkflowFileException.class, () -> check("""
                format: 1
                workflow: parquet
                parameters: { day: date }
                steps:
                  ventes: { type: ParquetReader, path: a, columns: { ville: string, montant: decimal } }
                  sortie: { type: ParquetWriter, from: ventes, %s }
                """.formatted(settings)));
        var problem = refused.problems().getFirst();
        assertTrue(problem.message().contains(expected), refused.getMessage());
        assertEquals(6, problem.line(), refused.getMessage());
    }

    /// Each line replaces one text of the file.
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    database: ventes, table: commandes | table: commandes                          | 5 | missing 'database'
                    database: ventes, table: commandes | database: "jdbc:postgresql://b/v", table: commandes | 5 | never an address
                    database: ventes, table: commandes | database: ventes, table: "a; drop table b" | 5 | invalid name 'a; drop table b' for a table
                    from: 0, to: 100                   | from: 100, to: 100                        | 5 | 'to' must be a whole number, at least 101
                    parts: 4                           | parts: 0                                  | 5 | 'parts' must be a whole number from 1 to 1000
                    parts: 4                           | part: 4                                   | 5 | missing 'parts'
                    prix: decimal                      | prix payé: decimal                        | 6 | the column 'prix payé' cannot be written
                    table: archives                    | table: archives, mode: append             | 6 | unknown setting 'mode'
                    """)
    void saysWhatToCorrectWithADatabase(String text, String wrong, int line, String expected) {
        String file = """
                format: 1
                workflow: base
                parameters: { day: date }
                steps:
                  lues: { type: JdbcReader, database: ventes, table: commandes, columns: { id: long, prix: decimal }, ranges: { column: id, from: 0, to: 100, parts: 4 } }
                  sortie: { type: JdbcWriter, from: lues, database: compta, table: archives }
                """;
        assertDoesNotThrow(() -> check(file));
        assertTrue(file.contains(text), text);
        var refused = assertThrows(WorkflowFileException.class, () -> check(file.replace(text, wrong)));
        var problem = refused.problems().getFirst();
        assertTrue(problem.message().contains(expected), refused.getMessage());
        assertEquals(line, problem.line(), refused.getMessage());
    }

    /// Each line replaces one text of the file.
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    map: stocks          | table: stocks         | 5 | missing 'map'
                    map: stocks          | map: " "              | 5 | 'map' is empty
                    map: stocks          | map: __legio.jobs     | 5 | '__legio.jobs' is a map of Legio itself
                    { id: long,          | { id: entier,         | 5 | unknown type 'entier'
                    map: archives        | map: __legio.jobs     | 6 | '__legio.jobs' is a map of Legio itself
                    , key: id            |                       | 6 | missing 'key'
                    key: id              | key: di               | 6 | unknown column 'di'. Expected one of: id, prix
                    key: id              | key: prix             | 6 | 'prix' is a decimal, and a key is a string, a long or a date
                    key: id              | key: id, clear: true  | 6 | unknown setting 'clear'
                    """)
    void saysWhatToCorrectWithAMap(String text, String wrong, int line, String expected) {
        String file = """
                format: 1
                workflow: maps
                parameters: { day: date }
                steps:
                  lues: { type: MapReader, map: stocks, columns: { id: long, prix: decimal } }
                  sortie: { type: MapWriter, from: lues, map: archives, key: id }
                """;
        assertDoesNotThrow(() -> check(file));
        assertTrue(file.contains(text), text);
        var refused =
                assertThrows(WorkflowFileException.class, () -> check(file.replace(text, wrong == null ? "" : wrong)));
        var problem = refused.problems().getFirst();
        assertTrue(problem.message().contains(expected), refused.getMessage());
        assertEquals(line, problem.line(), refused.getMessage());
    }

    /// Each line is a step that reads `ventes`, `villes` and `objectifs`.
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '~', textBlock = """
                    type: Join, left: ventes, right: villes                               | missing 'keyColumns'
                    type: Join, left: ventes, keyColumns: [ville]                         | missing 'right'
                    type: Join, from: ventes, left: ventes, right: villes, keyColumns: [ville] | unknown setting 'from'
                    type: Join, left: ventes, right: viles, keyColumns: [ville]           | unknown step 'viles': did you mean 'villes'?
                    type: Join, left: ventes, right: villes, keyColumns: []               | 'keyColumns' is empty
                    type: Join, left: ventes, right: villes, keyColumns: [ville, ville]   | 'ville' is given twice
                    type: Join, left: ventes, right: villes, keyColumns: [region]         | 'ventes' has no column 'region'
                    type: Join, left: ventes, right: villes, keyColumns: [montant]        | 'villes' has no column 'montant'
                    type: Join, left: ventes, right: villes, keyColumns: [ville], joinType: full | unknown join 'full'. Expected one of: inner, left, right, outer, semi, anti
                    type: Join, left: ventes, right: objectifs, keyColumns: [ville]       | two columns would be named 'montant': rename that of 'objectifs' before
                    type: Join, left: ventes, right: objectifs, keyColumns: [montant]     | 'montant' is a decimal in 'ventes' and a long in 'objectifs': change one before with Cast
                    type: Join, left: ventes, right: x, keyColumns: [ville]               | loop: x <- x
                    type: Lookup, from: ventes, keyColumns: [ville]                       | missing 'lookup'
                    type: Lookup, from: ventes, lookup: villes, keyColumns: [ville], take: [regoin] | 'villes' has no column 'regoin': did you mean 'region'?
                    type: Lookup, from: ventes, lookup: objectifs, keyColumns: [ville], take: [montant] | two columns would be named 'montant'
                    type: Union, from: ventes                                             | must be a list
                    type: Union, from: [ventes]                                           | name at least two steps
                    type: Union, from: [ventes, ventes]                                   | 'ventes' is given twice
                    type: Union, from: [ventes, ville]                                    | unknown step 'ville': did you mean 'villes'?
                    type: Union, from: [ventes, villes]                                   | 'villes' has no column 'montant'
                    type: Union, from: [objectifs, ventes]                                | 'montant' is a long in 'objectifs' and a decimal in 'ventes'
                    type: Union, from: [objectifs, larges]                                | 'larges' has a column 'zone' that 'objectifs' does not have
                    """)
    void saysWhatToCorrectWhenAStepReadsSeveral(String step, String expected) {
        var refused = assertThrows(WorkflowFileException.class, () -> check("""
                format: 1
                workflow: croisement
                parameters: { day: date }
                steps:
                  ventes: { type: CsvReader, path: a, columns: { ville: string, montant: decimal } }
                  villes: { type: CsvReader, path: b, columns: { ville: string, region: string } }
                  objectifs: { type: CsvReader, path: c, columns: { ville: string, montant: long } }
                  larges: { type: CsvReader, path: d, columns: { zone: string, montant: long, ville: string } }
                  x: { %s }
                  sortie: { type: CsvWriter, from: x, folder: x }
                """.formatted(step)));
        var problem = refused.problems().getFirst();
        assertTrue(problem.message().contains(expected), refused.getMessage());
        assertEquals(9, problem.line(), refused.getMessage());
    }

    @Test
    void refusesWhatIsNotAFile() {
        for (String text : List.of("", "- a", "a: b: c", "a: 1\na: 2", "a: &x [1]\nb: *x", "a: &x [*x]", "\"")) {
            assertThrows(WorkflowFileException.class, () -> WorkflowFile.parse(text), text);
        }
        assertThrows(WorkflowFileException.class, () -> WorkflowFile.parse("[".repeat(100_000)));
    }

    @Test
    void tellsEverythingAtOnce() {
        var refused = assertThrows(
                WorkflowFileException.class,
                () -> check(SALES.replace("\"montant > ${seuil}\"", "montnat > 1") + "  autre: { type: Rien }\n"));
        assertEquals(
                List.of("grosses", "autre"),
                refused.problems().stream()
                        .map(WorkflowFileException.Problem::step)
                        .toList());
        assertTrue(
                refused.getMessage().startsWith("line 11, step 'grosses': in 'montnat > 1', "), refused.getMessage());
    }

    @Test
    void valuesFollowTheirType() {
        var file = WorkflowFile.parse(SALES);
        for (var values : List.of(
                Map.<String, String>of(),
                Map.of("day", "31/12/2026"),
                Map.of("day", "2026-12-31", "seuil", "cent"),
                Map.of("day", "2026-12-31", "sueil", "1"))) {
            assertThrows(WorkflowFileException.class, () -> file.check(values), values.toString());
        }
    }

    /// A value cannot change the formula around it, nor leave the directory.
    @Test
    void valuesStayValues() {
        String text = SALES.replace("seuil: { type: decimal, default: \"100\" }", "seuil: string")
                .replace("\"montant > ${seuil}\"", "\"ville = ${seuil}\"");
        var file = WorkflowFile.parse(text);
        assertDoesNotThrow(() -> file.check(Map.of("day", "2026-12-31", "seuil", "x' or 'a' = 'a")));
        var outside = WorkflowFile.parse(text.replace("ventes/${day}", "${seuil}"));
        assertThrows(
                WorkflowFileException.class, () -> outside.check(Map.of("day", "2026-12-31", "seuil", "../secret")));
    }
}
