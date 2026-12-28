package io.fginc.legio.cli;

import java.util.List;
import picocli.CommandLine.ParseResult;

/**
 * What the user gave to one command.
 *
 * @param syntax   the command
 * @param line     its options, read by picocli
 * @param operands its arguments, the selected map included
 * @param shell    whether it was typed in a shell
 */
record Arguments(Syntax syntax, ParseResult line, List<String> operands, boolean shell) {

    /** Argument {@code index}, or null when it was left out. */
    String get(int index) {
        return index < operands.size() ? operands.get(index) : null;
    }

    boolean has(Option option) {
        return line.hasMatchedOption(option.longName());
    }

    /** The value of {@code option}, or {@code absent}. */
    <T> T value(Option option, T absent) {
        return line.matchedOptionValue(option.longName(), absent);
    }

    boolean json() {
        return has(Option.JSON);
    }

    /** Argument {@code index}, which must not be empty. */
    String filled(int index, String what) throws UsageException {
        if (get(index).isEmpty()) throw new UsageException("empty " + what);
        return get(index);
    }

    /** Argument {@code index}, a map an application may use. */
    String map(int index) throws UsageException {
        String map = get(index);
        if (map.isBlank()) throw new UsageException("empty map name");
        if (map.startsWith("__legio")) throw new UsageException("reserved map name");
        if (map.codePoints().anyMatch(Character::isISOControl)) {
            throw new UsageException("control character in map name");
        }
        return map;
    }

    /** The first argument, with the options that say how to reach this map. */
    LegioClient.Target target() throws UsageException {
        boolean replicated = has(Option.REPLICATED);
        if (replicated && has(Option.TTL)) throw new UsageException("--ttl requires put on a partitioned map");
        if (replicated && has(Option.CONSISTENCY))
            throw new UsageException("--consistency requires a single key on a partitioned map");
        return new LegioClient.Target(map(0), replicated, value(Option.CONSISTENCY, null));
    }

    /** The first argument, the name of a structure. */
    String structure() throws UsageException {
        String name = get(0);
        if (name.isBlank()
                || name.equals(".")
                || name.equals("..")
                || name.startsWith("__legio")
                || name.codePoints().anyMatch(Character::isISOControl))
            throw new UsageException("invalid structure name");
        return name;
    }

    /** Refuses a blank argument. */
    void requireText() throws UsageException {
        if (operands.stream().anyMatch(String::isBlank)) throw syntax.usage();
    }
}
