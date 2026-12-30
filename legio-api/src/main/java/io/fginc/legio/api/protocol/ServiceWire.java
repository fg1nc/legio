package io.fginc.legio.api.protocol;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.api.Services.Event;
import io.fginc.legio.api.Services.Kind;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Framing for format=fields. A tilde denotes null. A plus precedes every base64url field,
 * including the empty string. A record is always a single ASCII line. */
public final class ServiceWire {
    /** Wire compatibility is independent of the release number. */
    public static final String PROTOCOL_HEADER = "X-Legio-Protocol";

    public static final String PROTOCOL = "nuntius/1";

    /**
     * Beside {@link #PROTOCOL_HEADER} on the readiness answer: the {@link io.fginc.legio.api.Capabilities}
     * of the server, separated by commas. Absent from a server that has none. An optional operation also
     * needs a route of its own: an older server must refuse it, never run it as another operation.
     */
    public static final String CAPABILITIES_HEADER = "X-Legio-Capabilities";

    /**
     * The {@code error} of a 503 answer to a change of a reference that certainly did not take place.
     * Any other answer from 500 on leaves the outcome unknown, one made by a proxy included.
     */
    public static final String NOTHING_CHANGED = "nothing_changed";

    private ServiceWire() {}

    /** The value of {@link #CAPABILITIES_HEADER}. */
    public static String capabilities(Set<String> names) {
        return names.stream().sorted().collect(Collectors.joining(","));
    }

    /** Reads every value of {@link #CAPABILITIES_HEADER}. Unknown names are kept. */
    public static Set<String> capabilities(List<String> values) {
        return values.stream()
                .flatMap(value -> Arrays.stream(value.split(",")))
                .map(String::strip)
                .filter(name -> !name.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
    }

    public static boolean flag(String value) {
        if ("true".equals(value)) return true;
        if ("false".equals(value)) return false;
        throw new IllegalArgumentException("Invalid boolean in service response");
    }

    public static String fields(Object... fields) {
        return Arrays.stream(fields)
                .map(f -> f == null
                        ? "~"
                        : "+"
                                + Base64.getUrlEncoder()
                                        .withoutPadding()
                                        .encodeToString(f.toString().getBytes(UTF_8)))
                .collect(Collectors.joining("."));
    }

    public static List<String> parse(String text) {
        if (text.isEmpty()) return List.of();
        return Arrays.stream(text.split("[.]", -1))
                .map(f -> {
                    if (f.equals("~")) return (String) null;
                    if (!f.startsWith("+")) throw new IllegalArgumentException("Invalid service response");
                    return new String(Base64.getUrlDecoder().decode(f.substring(1)), UTF_8);
                })
                .toList();
    }

    public static String event(Event e) {
        return fields(e.cursor(), e.kind(), e.key(), e.oldValue(), e.value(), e.partition(), e.count());
    }

    public static Event event(String line) {
        var f = parse(line);
        if (f.size() != 7) throw new IllegalArgumentException("Invalid event");
        return new Event(
                Long.parseLong(f.get(0)),
                Kind.valueOf(f.get(1)),
                f.get(2),
                f.get(3),
                f.get(4),
                Integer.parseInt(f.get(5)),
                Long.parseLong(f.get(6)));
    }
}
