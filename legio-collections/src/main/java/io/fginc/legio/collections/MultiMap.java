package io.fginc.legio.collections;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.spi.EntryCommand;
import java.nio.ByteBuffer;
import java.util.List;

/**
 * A multimap of texts: one partition entry per key, in a reserved map shared by all the multimaps. The
 * key of an entry is the length of the multimap's name, that name, then the key. A handle writes nothing.
 */
final class MultiMap implements LegioMultiMap<String, String> {
    private final ServiceMaps maps;
    private final String name;

    MultiMap(MemberContext node, String name) {
        this.maps = node.maps(BufferCommands.SERVICE);
        this.name = name;
    }

    private EntryCommand.Reply execute(String key, EntryCommand command) {
        byte[] map = name.getBytes(UTF_8);
        byte[] entry = TextEntries.key(key).getBytes(UTF_8);
        byte[] stored = ByteBuffer.allocate(Integer.BYTES + map.length + entry.length)
                .putInt(map.length)
                .put(map)
                .put(entry)
                .array();
        return maps.execute(MultiMapCommands.MULTIMAPS, stored, command);
    }

    private static byte[] encode(String value) {
        return TextEntries.value(value).getBytes(UTF_8);
    }

    private static List<String> decode(byte[] entry) {
        return MultiMapCommands.values(entry).stream()
                .map(value -> new String(value, UTF_8))
                .toList();
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean add(String key, String value) {
        var reply = execute(key, new MultiMapCommands.Add(encode(value)));
        if (reply.value() != null)
            throw new IllegalStateException(
                    reply.value()[0] == MultiMapCommands.TOO_MANY_VALUES
                            ? "The key already holds " + MAX_VALUES + " values, the most a multimap keeps"
                            : "The values of the key would exceed " + MAX_BYTES + " bytes, the most a multimap keeps");
        return reply.flag();
    }

    @Override
    public List<String> values(String key) {
        return decode(execute(key, new MultiMapCommands.Values()).value());
    }

    @Override
    public int count(String key) {
        byte[] count = execute(key, new MultiMapCommands.Count()).value();
        return count == null ? 0 : ByteBuffer.wrap(count).getInt();
    }

    @Override
    public boolean remove(String key, String value) {
        return execute(key, new MultiMapCommands.Remove(encode(value))).flag();
    }

    @Override
    public List<String> removeAll(String key) {
        return decode(execute(key, new MultiMapCommands.RemoveAll()).value());
    }
}
