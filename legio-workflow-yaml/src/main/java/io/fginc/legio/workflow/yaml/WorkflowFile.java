package io.fginc.legio.workflow.yaml;

import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.workflow.Workflow;
import io.fginc.legio.workflow.WorkflowSource;
import io.fginc.legio.workflow.yaml.WorkflowFileException.Problem;
import io.fginc.legio.workflow.yaml.internal.Expr;
import io.fginc.legio.workflow.yaml.internal.Type;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.snakeyaml.engine.v2.nodes.Node;

/// A workflow described in a YAML file, made of ready-made steps.
///
/// ```yaml
/// format: 1
/// workflow: ventes-${day}
/// parameters:
///   day: date
/// steps:
///   ventes:
///     type: CsvReader
///     path: ventes/${day}.csv
///     columns: { ville: string, montant: decimal }
///   grosses: { type: RowFilter, from: ventes, filter: montant > 100 }
///   par-ville: { type: Aggregate, from: grosses.filter_on, groupBy: [ville], agg: { montant: sum } }
///   sortie: { type: CsvWriter, from: par-ville, folder: "rapports/${day}" }
/// ```
///
/// ```java
/// var file = WorkflowFile.read(Path.of("ventes.yaml"));
/// var workflow = file.workflow(DurableBatches.on(node, "objects"), Map.of("day", "2026-12-31"));
/// Workflows.on(node, "objects").submit(workflow);
/// ```
///
/// The members that compute need this module, and the directory of the files: the system property
/// `legio.workflow.files`, or the variable `LEGIO_WORKFLOW_FILES`.
public final class WorkflowFile {
    private static final int FORMAT = 1;
    private static final Pattern PARAMETER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_-]{1,100}");

    /// A value to give at each run.
    ///
    /// @param type `string`, `long`, `double`, `decimal`, `boolean` or `date`
    /// @param otherwise value used when none is given, or null if one is needed
    public record Parameter(String name, String type, String otherwise) {}

    private final String text;
    private final Node root;
    private final List<Parameter> parameters;

    private WorkflowFile(String text) {
        this.text = text;
        root = Settings.parse(text);
        var file = Settings.of(root, new Values(Map.of()));
        String format = file.raw("format");
        if (!format.equals("" + FORMAT)) {
            throw file.wrong("format", "unknown format '" + format + "': this version reads format " + FORMAT);
        }
        file.raw("workflow");
        parameters = file.has("parameters") ? parameters(file.under("parameters")) : List.of();
        file.under("steps");
        file.requireAllRead();
    }

    /// Reads a file.
    ///
    /// @throws WorkflowFileException if its structure is wrong. [#check] looks at the steps
    public static WorkflowFile read(Path file) throws IOException {
        return parse(Files.readString(file));
    }

    /// Reads the text of a file, in YAML or in JSON.
    ///
    /// @throws WorkflowFileException if its structure is wrong. [#check] looks at the steps
    public static WorkflowFile parse(String text) {
        return new WorkflowFile(text);
    }

    private static List<Parameter> parameters(Settings declared) {
        var parameters = new ArrayList<Parameter>();
        for (String name : declared.names()) {
            if (!PARAMETER.matcher(name).matches()) {
                throw declared.wrong(name, "invalid parameter name '" + name + "': use letters, digits and '_'");
            }
            boolean nested = declared.nested(name);
            var one = nested ? declared.under(name) : declared;
            String type = one.raw(nested ? "type" : name);
            if (Type.named(type) == null) {
                throw declared.wrong(name, "unknown type '" + type + "'. Expected one of: " + Type.names());
            }
            String otherwise = nested && one.has("default") ? one.raw("default") : null;
            if (nested) one.requireAllRead();
            parameters.add(new Parameter(name, Type.named(type).toString(), otherwise));
        }
        return List.copyOf(parameters);
    }

    /// The values to give to [#check] and [#workflow], in the order of the file.
    public List<Parameter> parameters() {
        return parameters;
    }

    /// Checks everything that does not need a cluster: the steps and what they read, their settings, the columns,
    /// the formulas and the values given.
    ///
    /// @param values text of each parameter, by name
    /// @return identifier of the workflow that these values give
    /// @throws WorkflowFileException with all that is to correct
    public String check(Map<String, String> values) {
        var compiled = compiled(values);
        compiled.workflow(
                new FrozenCode("0".repeat(64)), compiled.compiler().supposed(compiled.id()), source(compiled, values));
        return compiled.id();
    }

    /// Checks the file, then gives the workflow to submit. The same file with the same values gives the same
    /// workflow, even if a comment differs.
    ///
    /// The workflow keeps the text of the file and the values, and the operator pages show them. Never put a
    /// password in them.
    ///
    /// It also copies the maps that the file reads, as [DurableBatches#freeze] does: stop their writers first.
    /// The copy is made once for each identifier of a workflow, and found again afterwards, even if the map has
    /// changed.
    ///
    /// @param objects where the frozen objects are, the same as in [io.fginc.legio.workflow.Workflows#on]
    /// @param values text of each parameter, by name
    /// @throws WorkflowFileException with all that is to correct, or if a map cannot be copied: it is
    ///     empty, unknown, encrypted, or changed meanwhile
    public Workflow workflow(DurableBatches objects, Map<String, String> values) throws InterruptedException {
        var compiled = compiled(values);
        var copies = compiled.compiler().copies(compiled.id(), objects);
        try {
            return compiled.workflow(
                    objects.freezeCode(new ByteArrayInputStream(code())), copies, source(compiled, values));
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        }
    }

    record Compiled(String id, Compiler compiler) {
        Workflow workflow(FrozenCode code, Map<String, Snapshot> copies, WorkflowSource source) {
            return compiler.workflow(id, code, copies, source);
        }
    }

    /// @param given values that gave `compiled`
    WorkflowSource source(Compiled compiled, Map<String, String> given) {
        var values = parameters.stream()
                .map(parameter -> new WorkflowSource.Value(
                        parameter.name(),
                        compiled.compiler().value(parameter.name()),
                        given.containsKey(parameter.name())))
                .toList();
        String name = Settings.of(root, new Values(Map.of())).raw("workflow");
        return new WorkflowSource(name, text, values, compiled.compiler().places());
    }

    Compiled compiled(Map<String, String> given) {
        var values = values(given);
        var file = Settings.of(root, values);
        String id = file.text("workflow");
        if (!ID.matcher(id).matches()) {
            throw file.wrong(
                    "workflow",
                    "invalid name '" + id + "': use 1 to 100 letters without accents, digits, '_' or" + " '-'");
        }
        var compiler = new Compiler(file.under("steps"), values);
        compiler.check();
        return new Compiled(id, compiler);
    }

    private Values values(Map<String, String> given) {
        var problems = new ArrayList<Problem>();
        var names = parameters.stream().map(Parameter::name).toList();
        for (String name : given.keySet()) {
            if (names.contains(name)) continue;
            problems.add(
                    new Problem(0, null, "the file has no parameter '" + name + "'" + Words.expected(name, names)));
        }
        var constants = new LinkedHashMap<String, Expr.Constant>();
        for (var parameter : parameters) {
            String text = given.getOrDefault(parameter.name(), parameter.otherwise());
            if (text == null) {
                problems.add(new Problem(
                        0, null, "give a value to the parameter '" + parameter.name() + "', a " + parameter.type()));
                continue;
            }
            var type = Type.named(parameter.type());
            try {
                constants.put(parameter.name(), new Expr.Constant(type, (Serializable) type.parse(text)));
            } catch (RuntimeException wrong) {
                problems.add(new Problem(
                        0,
                        null,
                        "the parameter '" + parameter.name() + "' is a " + type + ", not '" + text + "'"
                                + (type == Type.DATE ? ": write it as 2026-12-31" : "")));
            }
        }
        if (!problems.isEmpty()) throw new WorkflowFileException(problems);
        return new Values(constants);
    }

    /// A JAR with [ReadyMade], the same on every member.
    private static byte[] code() throws IOException {
        String name = ReadyMade.class.getName().replace('.', '/') + ".class";
        var jar = new ByteArrayOutputStream();
        try (var type = ReadyMade.class.getResourceAsStream("ReadyMade.class");
                var zip = new ZipOutputStream(jar)) {
            zip.putNextEntry(new ZipEntry(name));
            type.transferTo(zip);
        }
        return jar.toByteArray();
    }
}
