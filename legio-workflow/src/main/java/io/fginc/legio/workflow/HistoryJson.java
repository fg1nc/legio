package io.fginc.legio.workflow;

import io.fginc.legio.workflow.WorkflowStatus.StepState;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/// The answers of [Conductors#answer], as JSON. Times are in milliseconds since 1970, an unknown number is `null`.
final class HistoryJson {
    private final StringBuilder out = new StringBuilder();
    private boolean comma;

    private HistoryJson() {}

    /// A workflow in the list, without its steps.
    ///
    /// @param steps number of steps in each state
    /// @param takeovers those still in its history
    record Line(WorkflowHistory history, Map<StepState, Long> steps, long takeovers) {}

    /// @param total workflows of the registry, those left out of the list included
    static String list(List<Line> lines, int total, long now) {
        var json = new HistoryJson();
        json.open('{').number("now", now).number("total", total).open("workflows", '[');
        for (var line : lines) {
            json.open('{').head(line.history()).number("takeovers", line.takeovers());
            var source = line.history().source();
            if (source != null) {
                json.open("file", '{')
                        .named(source)
                        .number("steps", source.steps().size())
                        .close('}');
            }
            json.open("steps", '{');
            line.steps().forEach((state, count) -> json.number(state.name(), count));
            json.close('}').close('}');
        }
        return json.close(']').close('}').out.toString();
    }

    static String one(WorkflowHistory history, long now) {
        var json = new HistoryJson();
        json.open('{')
                .number("now", now)
                .head(history)
                .text("code", history.code())
                .number("dropped", history.dropped());
        if (history.source() != null) json.source(history.source());
        json.open("steps", '[');
        for (var step : history.steps()) {
            json.open('{')
                    .text("name", step.name())
                    .text("key", step.key())
                    .text("kind", step.kind().name());
            json.texts("dependsOn", step.dependsOn())
                    .text("state", step.state().name())
                    .text("child", step.child())
                    .number("attempts", step.attempts())
                    .time("startedAt", step.startedAt())
                    .time("endedAt", step.endedAt());
            var usage = step.usage();
            if (usage != null) {
                json.open("usage", '{')
                        .text("job", usage.job())
                        .measure("done", usage.done())
                        .measure("total", usage.total())
                        .measure("failed", usage.failed())
                        .measure("tasks", usage.tasks())
                        .measure("retries", usage.retries())
                        .measure("stageMillis", usage.stageMillis())
                        .measure("shuffledBytes", usage.shuffledBytes())
                        .measure("receivedBytes", usage.receivedBytes())
                        .close('}');
            }
            json.close('}');
        }
        json.close(']').open("events", '[');
        for (var event : history.events()) {
            json.open('{')
                    .text("kind", event.kind().name())
                    .text("step", event.step())
                    .time("from", event.from())
                    .time("until", event.until())
                    .text("member", event.member())
                    .text("cause", event.cause() == null ? null : event.cause().name())
                    .number("attempt", event.attempt())
                    .number("count", event.count())
                    .text("error", event.error())
                    .close('}');
        }
        return json.close(']').close('}').out.toString();
    }

    private HistoryJson head(WorkflowHistory history) {
        return text("id", history.id())
                .text("state", history.state().name())
                .time("acceptedAt", history.acceptedAt())
                .text("submitter", history.submitter())
                .text("conductor", history.conductor())
                .time("decidedAt", history.decidedAt())
                .addresses(history.addresses());
    }

    private HistoryJson named(WorkflowSource source) {
        text("name", source.name()).open("values", '[');
        for (var value : source.values()) {
            open('{')
                    .text("name", value.name())
                    .text("text", value.text())
                    .flag("given", value.given())
                    .close('}');
        }
        return close(']');
    }

    private void source(WorkflowSource source) {
        open("file", '{').named(source).text("text", source.text()).open("steps", '[');
        for (var step : source.steps()) {
            open('{')
                    .text("name", step.name())
                    .text("type", step.type())
                    .number("line", step.line())
                    .number("lastLine", step.lastLine())
                    .texts("reads", step.reads())
                    .texts("computedBy", step.computedBy())
                    .close('}');
        }
        close(']').close('}');
    }

    private HistoryJson texts(String name, List<String> texts) {
        open(name, '[');
        for (String text : texts) element().quoted(text);
        return close(']');
    }

    private HistoryJson flag(String name, boolean value) {
        name(name);
        out.append(value);
        return this;
    }

    private HistoryJson addresses(Map<String, String> addresses) {
        open("addresses", '{');
        new TreeMap<>(addresses).forEach(this::text);
        return close('}');
    }

    private HistoryJson element() {
        if (comma) out.append(',');
        comma = true;
        return this;
    }

    private HistoryJson open(char bracket) {
        element();
        out.append(bracket);
        comma = false;
        return this;
    }

    private HistoryJson open(String name, char bracket) {
        name(name);
        out.append(bracket);
        comma = false;
        return this;
    }

    private HistoryJson close(char bracket) {
        out.append(bracket);
        comma = true;
        return this;
    }

    private void name(String name) {
        element();
        quoted(name);
        out.append(':');
    }

    private HistoryJson text(String name, String value) {
        name(name);
        if (value == null) out.append("null");
        else quoted(value);
        return this;
    }

    private HistoryJson number(String name, long value) {
        name(name);
        out.append(value);
        return this;
    }

    private HistoryJson measure(String name, long value) {
        name(name);
        out.append(value < 0 ? "null" : Long.toString(value));
        return this;
    }

    private HistoryJson time(String name, Instant time) {
        name(name);
        out.append(time == null ? "null" : Long.toString(time.toEpochMilli()));
        return this;
    }

    private void quoted(String text) {
        out.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '"' || c == '\\') out.append('\\').append(c);
            else if (c < ' ' || c > '~') out.append(String.format("\\u%04x", (int) c));
            else out.append(c);
        }
        out.append('"');
    }
}
