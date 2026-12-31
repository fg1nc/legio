package io.fginc.legio.workflow.yaml;

import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.workflow.Output;
import io.fginc.legio.workflow.Workflow;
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
import java.util.regex.Pattern;

/// Checks the steps of a file, then declares them in a [Workflow].
///
/// The steps of the file are not all steps of the workflow. The rows go through the light ones, such as a filter,
/// without being kept. The workflow has one step for each result that needs an exchange between the members or that
/// several steps read, and one for each writer.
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

    /// After [#check].
    Workflow workflow(String id, FrozenCode code) {
        var builder = Workflow.named(id, code);
        var kept = new HashMap<Port, Output<Row, Stored>>();
        for (var step : checked.values()) {
            var target = step.shape().target();
            if (target == null) continue;
            var from = new ArrayList<Output<Row, Stored>>();
            var plan = step.shape().planner().plan(null, plans(step, from, kept, builder));
            builder.export(step.name(), new Write(plan, from), target.destination(), target.target());
        }
        return builder.build();
    }

    private List<Plan> plans(
            Step step, List<Output<Row, Stored>> from, Map<Port, Output<Row, Stored>> kept, Workflow.Builder builder) {
        return step.inputs().stream()
                .map(input -> plan(input, from, kept, builder))
                .toList();
    }

    /// {@return the rows of an output, for a step of the workflow that reads `from`}
    private Plan plan(
            Port port, List<Output<Row, Stored>> from, Map<Port, Output<Row, Stored>> kept, Workflow.Builder builder) {
        var step = checked.get(port.step());
        var planner = step.shape().planner();
        if (!step.shape().exchanged() && readers.get(port) == 1) {
            return planner.plan(port.name(), plans(step, from, kept, builder));
        }
        var output = kept.get(port);
        if (output == null) {
            var read = new ArrayList<Output<Row, Stored>>();
            var plan = planner.plan(port.name(), plans(step, read, kept, builder));
            output = builder.dataset(name(port), new Compute(plan, read));
            kept.put(port, output);
        }
        if (!from.contains(output)) from.add(output);
        return new Plan.Kept(
                from.indexOf(output), columns(port).stream().map(Column::name).toList());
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
