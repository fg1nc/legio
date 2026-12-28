package io.fginc.legio.api.protocol;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.TextEntries;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;

/** UTF-8 fields encoded as unpadded base64url, colon-separated, one record per LF.
 * A page begins with its opaque next cursor (empty for the last page) and LF. */
public final class MapWire {
    private MapWire() {}

    public static final int MAX_REQUEST = 4 * 1024 * 1024;

    private static String field(String text) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(TextEntries.value(text).getBytes(UTF_8));
    }

    private static String parse(String field) {
        try {
            byte[] data = Base64.getUrlDecoder().decode(field);
            String value = UTF_8.newDecoder().decode(ByteBuffer.wrap(data)).toString();
            if (!field(value).equals(field)) throw new IllegalArgumentException("Non-canonical field");
            return value;
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Invalid UTF-8", e);
        }
    }

    public static String encode(Map<String, String> entries) {
        TextEntries.batchSize(entries.size());
        var lines = new StringJoiner("\n");
        entries.forEach((key, value) -> lines.add(field(TextEntries.key(key)) + ":" + field(value)));
        return lines.toString();
    }

    public static String keys(Set<String> keys) {
        TextEntries.batchSize(keys.size());
        var entries = new LinkedHashMap<String, String>();
        keys.forEach(key -> entries.put(key, ""));
        return encode(entries);
    }

    public static Map<String, String> decode(String body) {
        var result = new LinkedHashMap<String, String>();
        if (body.isEmpty()) return result;
        String[] lines = body.split("\n", LegioMap.MAX_ENTRIES + 1);
        TextEntries.batchSize(lines.length);
        for (String line : lines) {
            int split = line.indexOf(':');
            if (split < 1) throw new IllegalArgumentException("Missing key or value");
            String key = TextEntries.key(parse(line.substring(0, split)));
            if (result.put(key, parse(line.substring(split + 1))) != null)
                throw new IllegalArgumentException("Duplicate key");
        }
        return result;
    }

    public static String page(MapPage<Map.Entry<String, String>> page) {
        var entries = new LinkedHashMap<String, String>();
        for (var entry : page.items()) entries.put(entry.getKey(), entry.getValue());
        return (page.next() == null ? "" : page.next()) + "\n" + encode(entries);
    }

    public static MapPage<Map.Entry<String, String>> page(String body, int limit) {
        int split = body.indexOf('\n');
        if (split < 0) throw new IllegalArgumentException("Missing cursor");
        var entries = decode(body.substring(split + 1));
        if (entries.size() > limit) throw new IllegalArgumentException("Oversized page");
        return new MapPage<>(
                entries.entrySet().stream().map(Map.Entry::copyOf).toList(),
                split == 0 ? null : body.substring(0, split));
    }

    public static String comparison(String expected, String value) {
        return field(expected) + ":" + field(value);
    }

    public static String[] comparison(String body) {
        int split = body.indexOf(':');
        if (split < 0) throw new IllegalArgumentException("Expected two values");
        return new String[] {parse(body.substring(0, split)), parse(body.substring(split + 1))};
    }
}
