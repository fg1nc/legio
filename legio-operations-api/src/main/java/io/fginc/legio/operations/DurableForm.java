package io.fginc.legio.operations;

import io.fginc.legio.operations.DurableSubmissions.DurableRequest;
import io.fginc.legio.operations.DurableSubmissions.Limits;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Options of a durable batch as {@code key=value} pairs, shared by the command line and by the HTML form encoding
 * of the HTTP API: {@code id}, {@code class}, {@code from}, {@code to}, {@code output} and {@code code}, then the
 * optional {@code param.<name>}, {@code source}, {@code read}, {@code control}, {@code retain-ms},
 * {@code packets}, {@code bytes} and {@code packet-bytes}. Only {@code source} may be repeated.
 */
public final class DurableForm {
    private static final String PARAMETER = "param.";

    private DurableForm() {}

    /** One option. */
    public record Option(String key, String value) {
        /** Splits {@code key=value} at the first equals sign. */
        public static Option of(String text) {
            int equals = text.indexOf('=');
            if (equals < 1) throw new IllegalArgumentException("Expected key=value, not '" + text + "'");
            return new Option(text.substring(0, equals), text.substring(equals + 1));
        }
    }

    /** Reads the options, which must all be known and valid. */
    public static DurableRequest request(List<Option> options) {
        var single = new HashMap<String, String>();
        var parameters = new HashMap<String, String>();
        var sources = new ArrayList<String>();
        for (var option : options) {
            String key = option.key();
            if (key.equals("source")) {
                sources.add(option.value());
                continue;
            }
            boolean parameter = key.startsWith(PARAMETER) && key.length() > PARAMETER.length();
            String known = parameter
                    ? parameters.put(key.substring(PARAMETER.length()), option.value())
                    : single.put(key, option.value());
            if (known != null) throw new IllegalArgumentException(key + " is given twice");
        }
        var limits = Limits.DEFAULT;
        var request = new DurableRequest(
                required(single, "id"),
                required(single, "class"),
                number(single, "from", null),
                number(single, "to", null),
                required(single, "output"),
                required(single, "code"),
                parameters,
                sources,
                members(single, "read"),
                members(single, "control"),
                Duration.ofMillis(number(single, "retain-ms", 86_400_000L)),
                new Limits(
                        size(single, "packets", limits.packets()),
                        number(single, "bytes", limits.bytes()),
                        size(single, "packet-bytes", limits.packetBytes())));
        if (!single.isEmpty())
            throw new IllegalArgumentException(
                    "Unknown option " + single.keySet().stream().sorted().collect(Collectors.joining(", ")));
        return request;
    }

    private static String required(Map<String, String> options, String key) {
        String value = options.remove(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key);
        return value;
    }

    private static List<String> members(Map<String, String> options, String key) {
        String value = options.remove(key);
        if (value == null) return List.of();
        var members = List.of(value.split(",", -1));
        if (members.stream().anyMatch(String::isBlank))
            throw new IllegalArgumentException("Expected " + key + "=member,...");
        return members;
    }

    private static int size(Map<String, String> options, String key, long fallback) {
        long value = number(options, key, fallback);
        if (value != (int) value) throw new IllegalArgumentException(key + " is too large");
        return (int) value;
    }

    private static long number(Map<String, String> options, String key, Long fallback) {
        String value = fallback == null ? required(options, key) : options.remove(key);
        if (value == null) return fallback;
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException(key + " expects an integer, not '" + value + "'");
        }
    }

    /** The body of the HTTP request. */
    public static String encode(DurableRequest request) {
        var options = new ArrayList<Option>();
        options.add(new Option("id", request.id()));
        options.add(new Option("class", request.className()));
        options.add(new Option("from", Long.toString(request.start())));
        options.add(new Option("to", Long.toString(request.end())));
        options.add(new Option("output", request.outputMap()));
        options.add(new Option("code", request.code()));
        new TreeMap<>(request.parameters()).forEach((name, value) -> options.add(new Option(PARAMETER + name, value)));
        request.sources().forEach(source -> options.add(new Option("source", source)));
        if (!request.readers().isEmpty()) options.add(new Option("read", String.join(",", request.readers())));
        if (!request.controllers().isEmpty())
            options.add(new Option("control", String.join(",", request.controllers())));
        options.add(new Option("retain-ms", Long.toString(request.retention().toMillis())));
        options.add(new Option("packets", Integer.toString(request.limits().packets())));
        options.add(new Option("bytes", Long.toString(request.limits().bytes())));
        options.add(new Option("packet-bytes", Integer.toString(request.limits().packetBytes())));
        return form(options);
    }

    /** These options as {@code application/x-www-form-urlencoded}. */
    public static String form(List<Option> options) {
        return options.stream()
                .map(option -> escape(option.key()) + "=" + escape(option.value()))
                .collect(Collectors.joining("&"));
    }

    /** Reads {@code application/x-www-form-urlencoded}. */
    public static List<Option> parse(String form) {
        var options = new ArrayList<Option>();
        for (String pair : form.split("&")) {
            if (pair.isEmpty()) continue;
            var option = Option.of(pair);
            options.add(new Option(decode(option.key()), decode(option.value())));
        }
        return options;
    }

    private static String decode(String text) {
        return URLDecoder.decode(text, StandardCharsets.UTF_8);
    }

    /** Escapes like Python's urlencode, so that both clients send the same bytes. */
    private static String escape(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8)
                .replace("*", "%2A")
                .replace("%7E", "~");
    }
}
