package io.fginc.legio.workflow.yaml;

import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.MissingArtifactException;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.Output;
import io.fginc.legio.workflow.Workflow;
import io.fginc.legio.workflow.WorkflowSource;
import io.fginc.legio.workflow.yaml.Component.Input;
import io.fginc.legio.workflow.yaml.Component.Shape;
import io.fginc.legio.workflow.yaml.Component.Source;
import io.fginc.legio.workflow.yaml.WorkflowFileException.Problem;
import io.fginc.legio.workflow.yaml.internal.Column;
import io.fginc.legio.workflow.yaml.internal.Compute;
import io.fginc.legio.workflow.yaml.internal.Plan;
import io.fginc.legio.workflow.yaml.internal.Stored;
import io.fginc.legio.workflow.yaml.internal.Write;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Pattern;

/// Checks the steps of a file, then declares them in a [Workflow].
///
/// The steps of the file are not all steps of the workflow. The rows go through the light ones, such as a filter,
/// without being kept. The workflow has one step for each result that needs an exchange between the members or that
/// several steps read, and one for each writer. A map to read is an input of the workflow.
final class Compiler {
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    /// Keeps small the depth of what a workflow holds.
    private static final int MAX_STEPS = 500;

    /// One output of a step.
    private record Port(String step, String name) {}

    /// @param inputs what it reads
    private record Step(String name, int line, List<Port> inputs, Shape shape) {}

    private final Settings steps;
    private final Values values;
    private final List<Problem> problems = new ArrayList<>();
    /// The steps already checked. A wrong one has no value.
    private final Map<String, Step> checked = new LinkedHashMap<>();
    private final LinkedHashSet<String> path = new LinkedHashSet<>();
    private final Map<Port, Integer> readers = new HashMap<>();

    Compiler(Settings steps, Values values) {
        this.steps = steps;
        this.values = values;
    }

    /// @throws WorkflowFileException with everything to correct
    void check() {
        if (steps.names().isEmpty()) throw steps.wrong("", "'steps' is empty");
        if (steps.names().size() > MAX_STEPS) {
            throw steps.wrong("", "the file has more than " + MAX_STEPS + " steps");
        }
        for (String name : steps.names()) {
            if (!checked.containsKey(name)) step(name);
        }
        if (problems.isEmpty()) requireRead();
        if (problems.isEmpty()) return;
        problems.sort(Comparator.comparingInt(Problem::line));
        throw new WorkflowFileException(problems);
    }

    /// {@return the step once checked, or null if it is wrong}
    private Step step(String name) {
        if (checked.containsKey(name)) return checked.get(name);
        Step step = null;
        path.add(name);
        try {
            step = checked(name);
        } catch (WorkflowFileException wrong) {
            problems.addAll(wrong.problems());
        }
        path.remove(name);
        checked.put(name, step);
        return step;
    }

    private Step checked(String name) {
        if (!NAME.matcher(name).matches()) {
            throw steps.wrong(
                    name,
                    "invalid step name '" + name + "': use 1 to 64 letters without accents, digits, '_'" + " or '-'");
        }
        var settings = steps.step(name);
        String type = settings.raw("type");
        var component = Component.named(type);
        if (component == null) {
            throw settings.wrong("type", "unknown type '" + type + "'" + Words.expected(type, Component.types()));
        }
        if (!component.reads() && settings.has("from")) {
            throw settings.wrong("from", "a " + type + " reads no other step: remove 'from'");
        }
        var ports = new ArrayList<Port>();
        var inputs = new ArrayList<Input>();
        var sources = component.sources(settings);
        for (var source : sources) {
            var port = input(settings, source);
            if (port == null) continue;
            ports.add(port);
            inputs.add(new Input(source.name(), columns(port)));
        }
        if (ports.size() < sources.size()) return null;
        var shape = component.shape(inputs, settings, values);
        settings.requireAllRead();
        return new Step(name, settings.line(), List.copyOf(ports), shape);
    }

    private List<Column> columns(Port port) {
        return checked.get(port.step()).shape().ports().get(port.name());
    }

    /// {@return the output that a setting names, or null if its step is wrong}
    private Port input(Settings settings, Source source) {
        String setting = source.setting();
        String from = source.name();
        int dot = from.indexOf('.');
        String name = dot < 0 ? from : from.substring(0, dot);
        if (!steps.names().contains(name)) {
            throw settings.wrong(setting, "unknown step '" + name + "'" + Words.expected(name, steps.names()));
        }
        if (path.contains(name)) {
            var loop = new ArrayList<>(path);
            loop.subList(0, loop.indexOf(name)).clear();
            loop.add(name);
            throw settings.wrong(setting, "the steps read each other in a loop: " + String.join(" <- ", loop));
        }
        var read = step(name);
        if (read == null) return null;
        var ports = read.shape().ports().sequencedKeySet();
        if (ports.isEmpty()) throw settings.wrong(setting, "'" + name + "' writes its rows, no step can read them");
        String port = dot < 0 ? ports.getFirst() : from.substring(dot + 1);
        if (dot < 0 && ports.size() > 1) {
            throw settings.wrong(
                    setting,
                    "'" + name + "' has several outputs: write "
                            + String.join(
                                    " or ",
                                    ports.stream().map(p -> name + "." + p).toList()));
        }
        if (!ports.contains(port)) {
            throw settings.wrong(setting, "'" + name + "' has no output '" + port + "'" + Words.expected(port, ports));
        }
        return new Port(name, port);
    }

    /// Refuses a step whose result goes nowhere, and counts the readers of the others.
    private void requireRead() {
        for (var step : checked.values()) {
            if (step.shape().target() != null) count(step);
        }
        var read = new LinkedHashSet<String>();
        readers.keySet().forEach(port -> read.add(port.step()));
        for (var step : checked.values()) {
            if (step.shape().target() != null || read.contains(step.name())) continue;
            problems.add(new Problem(
                    step.line(), step.name(), "no writer uses its rows: add a CsvWriter, or remove this step"));
        }
    }

    private void count(Step step) {
        for (var input : step.inputs()) {
            if (readers.merge(input, 1, Integer::sum) == 1) count(checked.get(input.step()));
        }
    }

    // --- declaration

    /// {@return the maps to freeze, each with the first step that reads it}
    private Map<String, Step> read() {
        var maps = new LinkedHashMap<String, Step>();
        for (var step : checked.values()) {
            if (step.shape().frozen()) maps.putIfAbsent(step.shape().map(), step);
        }
        return maps;
    }

    private static String copy(String id, String map) {
        return id + "/" + map;
    }

    /// Copies the maps the file reads, after [#check]. Asking again for the same workflow gives the same
    /// copies, even if the maps have changed since.
    ///
    /// @param id identifier of the workflow
    Map<String, Snapshot> copies(String id, DurableBatches objects) throws InterruptedException {
        for (var step : checked.values()) {
            String map = step.shape().map();
            if (map == null || !objects.keeps(map)) continue;
            throw new WorkflowFileException(
                    step.line(),
                    step.name(),
                    "'" + map + "' keeps the frozen objects of the workflows: name another map");
        }
        var copies = new HashMap<String, Snapshot>();
        for (var one : read().entrySet()) {
            String map = one.getKey();
            copies.put(map, copy(copy(id, map), map, one.getValue(), objects));
        }
        return copies;
    }

    private static Snapshot copy(String name, String map, Step step, DurableBatches objects)
            throws InterruptedException {
        try {
            return objects.snapshot(name);
        } catch (MissingArtifactException none) {
            // made below
        }
        try {
            return objects.freeze(name, map);
        } catch (IllegalArgumentException | IllegalStateException refused) {
            var wrong = new WorkflowFileException(step.line(), step.name(), refused.getMessage());
            wrong.initCause(refused);
            throw wrong;
        }
    }

    /// Copies that do not exist, to check a file without a cluster.
    Map<String, Snapshot> supposed(String id) {
        var copies = new HashMap<String, Snapshot>();
        for (String map : read().keySet()) copies.put(map, new Snapshot(copy(id, map), map, 1, "0".repeat(64)));
        return copies;
    }

    /// Outputs that one step of the workflow reads.
    private record Reads(List<Output<Row, Stored>> steps, List<Output<Object, Row>> maps) {
        Reads() {
            this(new ArrayList<>(), new ArrayList<>());
        }
    }

    /// What is declared so far.
    private record Declared(
            Workflow.Builder builder,
            Map<String, Snapshot> copies,
            Map<Port, Output<Row, Stored>> steps,
            Map<Port, Output<Object, Row>> maps) {}

    /// After [#check].
    ///
    /// @param copies one for each map that the file reads
    Workflow workflow(String id, FrozenCode code, Map<String, Snapshot> copies, WorkflowSource source) {
        var builder = Workflow.named(id, code).source(source);
        var declared = new Declared(builder, copies, new HashMap<>(), new HashMap<>());
        for (var step : checked.values()) {
            var target = step.shape().target();
            if (target == null) continue;
            var reads = new Reads();
            var plan = step.shape().planner().plan(null, plans(step, reads, declared));
            var write = new Write(plan, reads.steps(), reads.maps());
            declared.builder().export(step.name(), write, target.destination(), target.target());
        }
        return declared.builder().build();
    }

    private List<Plan> plans(Step step, Reads reads, Declared declared) {
        return step.inputs().stream().map(input -> plan(input, reads, declared)).toList();
    }

    /// {@return the rows of an output, for a step of the workflow that adds to `reads` what it needs}
    private Plan plan(Port port, Reads reads, Declared declared) {
        var step = checked.get(port.step());
        var shape = step.shape();
        if (shape.frozen()) {
            var input = declared.maps()
                    .computeIfAbsent(
                            port,
                            first -> declared.builder()
                                    .input(step.name(), declared.copies().get(shape.map()), Object.class, Row.class));
            return new Plan.Frozen(place(input, reads.maps()), shape.map(), columns(port));
        }
        if (light(port)) {
            return shape.planner().plan(port.name(), plans(step, reads, declared));
        }
        var output = declared.steps().get(port);
        if (output == null) {
            var own = new Reads();
            var plan = shape.planner().plan(port.name(), plans(step, own, declared));
            output = declared.builder().dataset(name(port), new Compute(plan, own.steps(), own.maps()));
            declared.steps().put(port, output);
        }
        return new Plan.Kept(
                place(output, reads.steps()),
                columns(port).stream().map(Column::name).toList());
    }

    /// Whether the rows of an output are computed with the step that reads them.
    private boolean light(Port port) {
        return !checked.get(port.step()).shape().exchanged() && readers.get(port) == 1;
    }

    // --- description

    /// {@return the text of a parameter in this run}
    String value(String parameter) {
        return values.text(parameter);
    }

    /// {@return the steps of the file, with the steps of [#workflow] that compute each one} After [#check].
    List<WorkflowSource.Step> places() {
        var places = new HashMap<String, TreeSet<String>>();
        for (var step : checked.values()) {
            if (step.shape().target() != null) place(step, step.name(), places);
        }
        return steps.names().stream()
                .map(name -> {
                    var step = checked.get(name);
                    return new WorkflowSource.Step(
                            name,
                            steps.step(name).raw("type"),
                            step.line(),
                            steps.lastLine(name),
                            step.inputs().stream().map(this::written).toList(),
                            List.copyOf(places.getOrDefault(name, new TreeSet<>())));
                })
                .toList();
    }

    /// @param host step of the workflow that computes this one
    private void place(Step step, String host, Map<String, TreeSet<String>> places) {
        if (!places.computeIfAbsent(step.name(), name -> new TreeSet<>()).add(host)) return;
        for (var input : step.inputs()) {
            var read = checked.get(input.step());
            if (!read.shape().frozen()) place(read, light(input) ? host : name(input), places);
        }
    }

    /// {@return the output as a file names it}
    private String written(Port port) {
        boolean alone = checked.get(port.step()).shape().ports().size() == 1;
        return alone ? port.step() : port.step() + "." + port.name();
    }

    /// {@return the place of an output among those a step reads, where it is added if needed}
    private static <T> int place(T output, List<T> read) {
        if (!read.contains(output)) read.add(output);
        return read.indexOf(output);
    }

    /// The first output of a step has its name.
    private String name(Port port) {
        var step = checked.get(port.step());
        if (step.shape().ports().firstEntry().getKey().equals(port.name())) return step.name();
        String name = step.name() + "-" + port.name();
        if (NAME.matcher(name).matches() && !checked.containsKey(name)) return name;
        throw new WorkflowFileException(
                step.line(),
                step.name(),
                "its output '" + port.name() + "' cannot be named '" + name
                        + "': choose a shorter name, or another one, for this step");
    }
}
