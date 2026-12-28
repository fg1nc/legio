package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.cli.CommandSession;
import java.util.ArrayList;
import java.util.List;

/** A console output that keeps its lines, without colors. */
final class Captured {

    private final List<String> lines = new ArrayList<>();
    final ConsoleOutput out = new ConsoleOutput(this::add, false);

    ConsoleShell compute(LegioNode legio) {
        CommandSession session = new CommandSession(new EmbeddedClient(legio), out::println, out::error);
        return new ConsoleShell(session, List.of(new ComputeCommands(legio, session, out).group()), "", out);
    }

    private synchronized void add(String text) {
        lines.addAll(List.of(text.split("\r?\n", -1)));
    }

    synchronized List<String> lines() {
        return List.copyOf(lines);
    }

    synchronized String last() {
        return lines.get(lines.size() - 1);
    }

    synchronized List<String> tail(int n) {
        return List.copyOf(lines.subList(lines.size() - n, lines.size()));
    }

    synchronized void clear() {
        lines.clear();
    }
}
