package io.fginc.legio.console;

import java.util.List;

/**
 * Commands listed together under a title by {@code help}.
 *
 * @param title e.g. {@code Cluster}
 * @param commands picocli {@code @Command} instances, in the order {@code help} lists them
 */
record CommandGroup(String title, List<ConsoleCommand> commands) {

    CommandGroup {
        commands = List.copyOf(commands);
    }

    CommandGroup(String title, ConsoleCommand... commands) {
        this(title, List.of(commands));
    }
}
