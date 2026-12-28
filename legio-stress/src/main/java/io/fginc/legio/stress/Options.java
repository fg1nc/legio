package io.fginc.legio.stress;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** {@code --name value} arguments, each read at most once; an unknown name is refused by {@link #done()}. */
final class Options {
    private final Map<String, String> values = new LinkedHashMap<>();
    private final Set<String> read = new HashSet<>();

    Options(List<String> args) {
        for (int i = 0; i < args.size(); i++) {
            String name = args.get(i);
            if (!name.startsWith("--") || i + 1 >= args.size())
                throw new IllegalArgumentException("Expected --name value, got " + name);
            values.put(name.substring(2), args.get(++i));
        }
    }

    String text(String name, String fallback) {
        read.add(name);
        return values.getOrDefault(name, fallback);
    }

    String required(String name) {
        String value = text(name, null);
        if (value == null) throw new IllegalArgumentException("Missing --" + name);
        return value;
    }

    int integer(String name, int fallback) {
        return Integer.parseInt(text(name, Integer.toString(fallback)));
    }

    long number(String name, long fallback) {
        return Long.parseLong(text(name, Long.toString(fallback)));
    }

    double decimal(String name, double fallback) {
        return Double.parseDouble(text(name, Double.toString(fallback)));
    }

    boolean flag(String name, boolean fallback) {
        String value = text(name, Boolean.toString(fallback));
        if (!value.equals("true") && !value.equals("false"))
            throw new IllegalArgumentException("--" + name + " expects true or false");
        return value.equals("true");
    }

    /** {@code 90s}, {@code 30m}, {@code 2h} or a number of seconds. */
    Duration duration(String name, String fallback) {
        return parseDuration(text(name, fallback));
    }

    List<String> list(String name, String fallback) {
        var out = new ArrayList<String>();
        for (String part : text(name, fallback).split(",")) if (!part.isBlank()) out.add(part.strip());
        return out;
    }

    static Duration parseDuration(String text) {
        String t = text.strip();
        char unit = t.charAt(t.length() - 1);
        if (Character.isDigit(unit)) return Duration.ofSeconds(Long.parseLong(t));
        long n = Long.parseLong(t.substring(0, t.length() - 1));
        return switch (unit) {
            case 's' -> Duration.ofSeconds(n);
            case 'm' -> Duration.ofMinutes(n);
            case 'h' -> Duration.ofHours(n);
            default -> throw new IllegalArgumentException("Duration as 90s, 30m or 2h: " + text);
        };
    }

    void done() {
        var unknown = new ArrayList<>(values.keySet());
        unknown.removeAll(read);
        if (!unknown.isEmpty())
            throw new IllegalArgumentException("Unknown options: --" + String.join(", --", unknown));
    }
}
