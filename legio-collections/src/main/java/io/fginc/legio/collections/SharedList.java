package io.fginc.legio.collections;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.MemberContext;
import io.fginc.legio.ServiceMaps;
import io.fginc.legio.api.LegioList;
import io.fginc.legio.api.protocol.ListWire;
import io.fginc.legio.spi.EntryCommand;
import java.nio.ByteBuffer;

/** A list of texts: one partition entry ({@link ListCommands}). A handle writes nothing. */
final class SharedList implements LegioList<String> {
    private final ServiceMaps maps;
    private final String name;

    SharedList(MemberContext node, String name) {
        this.maps = node.maps(BufferCommands.SERVICE);
        this.name = name;
    }

    private EntryCommand.Reply execute(EntryCommand command) {
        return maps.execute(ListCommands.LISTS, name.getBytes(UTF_8), command);
    }

    private byte[] write(int index, EntryCommand command) {
        var reply = execute(command);
        if (reply.flag()) return reply.value();
        if (reply.value().length == Integer.BYTES)
            throw outside(index, ByteBuffer.wrap(reply.value()).getInt());
        throw reply.value()[0] == ListCommands.TOO_MANY_ELEMENTS
                ? new IllegalStateException("The list already holds " + MAX_SIZE + " elements, the most it keeps")
                : ListWire.tooManyBytes();
    }

    private static IndexOutOfBoundsException outside(int index, int size) {
        return new IndexOutOfBoundsException("Index " + index + " outside a list of " + size + " elements");
    }

    private ListCommands.Found read(int index, int max) {
        return ListCommands.Found.decode(
                execute(new ListCommands.Read(index, ListCommands.ANY, max)).value());
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public int add(String element) {
        byte[] index = write(ListCommands.END, new ListCommands.Insert(ListCommands.END, ListWire.element(element)));
        return ByteBuffer.wrap(index).getInt();
    }

    @Override
    public void add(int index, String element) {
        write(index, new ListCommands.Insert(ListWire.index(index), ListWire.element(element)));
    }

    @Override
    public String get(int index) {
        var found = read(ListWire.index(index), 1);
        if (found.elements().isEmpty()) throw outside(index, found.size());
        return new String(found.elements().getFirst(), UTF_8);
    }

    @Override
    public String set(int index, String element) {
        return new String(write(index, new ListCommands.Set(ListWire.index(index), ListWire.element(element))), UTF_8);
    }

    @Override
    public String remove(int index) {
        return new String(write(index, new ListCommands.Remove(ListWire.index(index))), UTF_8);
    }

    @Override
    public int size() {
        return read(0, 0).size();
    }

    @Override
    public Page<String> page(String cursor, int limit) {
        ListWire.limit(limit);
        var from = cursor == null ? new ListWire.Position(0, ListCommands.ANY) : ListWire.position(cursor);
        var reply = execute(new ListCommands.Read(from.index(), from.order(), limit));
        if (!reply.flag()) throw ListWire.moved(name);
        var found = ListCommands.Found.decode(reply.value());
        int next = from.index() + found.elements().size();
        return new Page<>(
                found.elements().stream().map(e -> new String(e, UTF_8)).toList(),
                next < found.size() ? new ListWire.Position(next, found.order()).cursor() : null);
    }
}
