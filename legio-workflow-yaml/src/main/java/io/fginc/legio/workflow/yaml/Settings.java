package io.fginc.legio.workflow.yaml;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.snakeyaml.engine.v2.api.LoadSettings;
import org.snakeyaml.engine.v2.common.FlowStyle;
import org.snakeyaml.engine.v2.composer.Composer;
import org.snakeyaml.engine.v2.exceptions.MarkedYamlEngineException;
import org.snakeyaml.engine.v2.exceptions.YamlEngineException;
import org.snakeyaml.engine.v2.nodes.MappingNode;
import org.snakeyaml.engine.v2.nodes.Node;
import org.snakeyaml.engine.v2.nodes.ScalarNode;
import org.snakeyaml.engine.v2.nodes.SequenceNode;
import org.snakeyaml.engine.v2.nodes.Tag;
import org.snakeyaml.engine.v2.parser.ParserImpl;
import org.snakeyaml.engine.v2.scanner.StreamReader;

/// A mapping of the file, which refuses what nobody reads. Every method that takes a name marks it as read, and
/// throws a [WorkflowFileException] with the line if the value is not what is asked.
final class Settings {
    private static final int MAX_LENGTH = 1024 * 1024;

    private final String step;
    private final Values values;
    private final int line;
    private final Map<String, Node> nodes = new LinkedHashMap<>();
    private final Map<String, Integer> lines = new HashMap<>();
    private final Set<String> read = new LinkedHashSet<>();

    private Settings(String step, Values values, int line, Node node) {
        this.step = step;
        this.values = values;
        this.line = line;
        if (!(node instanceof MappingNode mapping)) throw wrong(line(node), "expected settings, such as 'name: value'");
        for (var pair : mapping.getValue()) {
            if (!(pair.getKeyNode() instanceof ScalarNode key)) {
                throw wrong(line(pair.getKeyNode()), "expected a name before ':'");
            }
            lines.put(key.getValue(), line(key));
            if (nodes.putIfAbsent(key.getValue(), pair.getValueNode()) != null) {
                throw wrong(line(key), "'" + key.getValue() + "' is given twice");
            }
        }
    }

    /// Reads a file, which is one mapping.
    static Node parse(String text) {
        if (text.length() > MAX_LENGTH) throw new WorkflowFileException(0, null, "the file exceeds 1 MiB");
        try {
            var settings = LoadSettings.builder().setLabel("workflow").build();
            var node = new Composer(settings, new ParserImpl(settings, new StreamReader(settings, text)))
                    .getSingleNode()
                    .orElse(null);
            if (node == null) throw new WorkflowFileException(1, null, "the file is empty");
            requireTree(node, Collections.newSetFromMap(new IdentityHashMap<>()));
            return node;
        } catch (MarkedYamlEngineException failure) {
            var mark = failure.getProblemMark().or(failure::getContextMark);
            // {filter: a in (1, 2)}
            boolean comma = failure.getProblem().startsWith("expected ','");
            throw new WorkflowFileException(
                    mark.map(m -> m.getLine() + 1).orElse(0),
                    null,
                    "not valid YAML, " + failure.getProblem()
                            + (comma ? ". Put quotes around a value that holds a comma" : ""));
        } catch (YamlEngineException failure) {
            throw new WorkflowFileException(0, null, "not valid YAML, " + failure.getMessage());
        } catch (StackOverflowError tooDeep) {
            throw new WorkflowFileException(0, null, "the file is nested too deep");
        }
    }

    /// An alias would show one part of the file in several places, or in itself.
    private static void requireTree(Node node, Set<Node> seen) {
        if (!seen.add(node)) {
            throw new WorkflowFileException(line(node), null, "aliases are not supported: write the value again");
        }
        switch (node) {
            case MappingNode mapping ->
                mapping.getValue().forEach(pair -> {
                    requireTree(pair.getKeyNode(), seen);
                    requireTree(pair.getValueNode(), seen);
                });
            case SequenceNode sequence -> sequence.getValue().forEach(element -> requireTree(element, seen));
            default -> {
                // a scalar holds nothing
            }
        }
    }

    static Settings of(Node node, Values values) {
        return new Settings(null, values, line(node), node);
    }

    private static int line(Node node) {
        return node.getStartMark().map(mark -> mark.getLine() + 1).orElse(0);
    }

    /// The line where the name of this mapping is.
    int line() {
        return line;
    }

    int line(String name) {
        var node = nodes.get(name);
        return node == null ? line : line(node);
    }

    /// The last line of a setting.
    int lastLine(String name) {
        var node = nodes.get(name);
        while (!(node instanceof ScalarNode)) {
            if (node instanceof MappingNode mapping && mapping.getFlowStyle() == FlowStyle.BLOCK) {
                node = mapping.getValue().getLast().getValueNode();
            } else if (node instanceof SequenceNode sequence && sequence.getFlowStyle() == FlowStyle.BLOCK) {
                node = sequence.getValue().getLast();
            } else {
                break;
            }
        }
        // A text on several lines ends where the next line starts.
        return node.getEndMark()
                .map(mark -> mark.getColumn() == 0 ? mark.getLine() : mark.getLine() + 1)
                .orElse(line(name));
    }

    Set<String> names() {
        return Collections.unmodifiableSet(nodes.keySet());
    }

    boolean has(String name) {
        read.add(name);
        var node = nodes.get(name);
        return node != null && !node.getTag().equals(Tag.NULL);
    }

    private WorkflowFileException wrong(int line, String message) {
        return new WorkflowFileException(line, step, message);
    }

    /// {@return a refusal at the line of this setting}
    WorkflowFileException wrong(String name, String message) {
        return wrong(line(name), message);
    }

    private Node required(String name) {
        if (has(name)) return nodes.get(name);
        throw wrong(line(name), "missing '" + name + "'");
    }

    /// The text of a setting, with the values of the parameters.
    String text(String name) {
        return filled(name, raw(name));
    }

    String text(String name, String otherwise) {
        return has(name) ? text(name) : otherwise;
    }

    /// The text as the file gives it.
    String raw(String name) {
        return scalar(name, required(name));
    }

    private String scalar(String name, Node node) {
        if (node instanceof ScalarNode scalar && !node.getTag().equals(Tag.NULL)) return scalar.getValue();
        throw wrong(line(node), "'" + name + "' must be one value");
    }

    private String filled(String name, String text) {
        try {
            return values.in(text);
        } catch (IllegalArgumentException unknown) {
            throw wrong(name, unknown.getMessage());
        }
    }

    boolean flag(String name, boolean otherwise) {
        if (!has(name)) return otherwise;
        return switch (raw(name)) {
            case "true" -> true;
            case "false" -> false;
            default -> throw wrong(name, "'" + name + "' must be true or false");
        };
    }

    char character(String name, char otherwise) {
        if (!has(name)) return otherwise;
        String text = raw(name);
        if (text.length() == 1) return text.charAt(0);
        throw wrong(name, "'" + name + "' must be one character");
    }

    long number(String name, long least, long most) {
        try {
            long number = Long.parseLong(text(name));
            if (number >= least && number <= most) return number;
        } catch (NumberFormatException notANumber) {
            // refused below
        }
        throw wrong(
                name,
                "'" + name + "' must be a whole number"
                        + (most == Long.MAX_VALUE ? ", at least " + least : " from " + least + " to " + most));
    }

    /// A list of texts, which can be empty.
    List<String> list(String name) {
        var node = required(name);
        if (!(node instanceof SequenceNode sequence)) {
            throw wrong(line(node), "'" + name + "' must be a list, such as [a, b]");
        }
        return sequence.getValue().stream()
                .map(element -> filled(name, scalar(name, element)))
                .toList();
    }

    /// Settings under a name.
    Settings under(String name) {
        return new Settings(step, values, lines.getOrDefault(name, line), required(name));
    }

    /// The settings of one step, named in what they refuse.
    Settings step(String name) {
        return new Settings(name, values, lines.get(name), required(name));
    }

    /// Whether the value is itself a mapping.
    boolean nested(String name) {
        return required(name) instanceof MappingNode;
    }

    /// Refuses the names that nothing read.
    void requireAllRead() {
        for (String name : nodes.keySet()) {
            if (read.contains(name)) continue;
            // In {a: x, b}, or in a formula with a comma, b is a name without a value.
            boolean cut = nodes.get(name).getTag().equals(Tag.NULL);
            throw wrong(
                    name,
                    "unknown setting '" + name + "'"
                            + (cut
                                    ? ": put quotes around a value that holds a comma"
                                    : Words.expected(name, notGiven())));
        }
    }

    private Collection<String> notGiven() {
        return read.stream().filter(name -> !nodes.containsKey(name)).toList();
    }
}
