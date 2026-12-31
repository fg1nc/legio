package io.fginc.legio.api.protocol;

import io.fginc.legio.api.DistributedObjects.Inventory;
import io.fginc.legio.api.DistributedObjects.Ref;
import io.fginc.legio.api.DistributedObjects.Statistics;
import io.fginc.legio.api.Observation;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** The answers about the objects of the cluster, one {@link ServiceWire} record per line. */
public final class ObjectsWire {
    private static final String CLUSTER = "cluster";
    private static final String LOCAL = "local";

    private ObjectsWire() {}

    /** Whether the inventory is complete, then one line per object: its type and its name. */
    public static String encode(Inventory inventory) {
        List<String> lines = new ArrayList<>(inventory.objects().size() + 1);
        lines.add(ServiceWire.fields(inventory.complete()));
        for (Ref object : inventory.objects()) lines.add(encode(object));
        return String.join("\n", lines);
    }

    private static String encode(Ref object) {
        return ServiceWire.fields(object.type(), object.name());
    }

    public static Inventory inventory(String text) {
        var lines = List.of(text.split("\n", -1));
        List<Ref> objects = new ArrayList<>(lines.size());
        for (String line : lines.subList(1, lines.size())) {
            var fields = required(line, 2);
            objects.add(new Ref(fields.get(0), fields.get(1)));
        }
        return new Inventory(ServiceWire.flag(required(lines.get(0), 1).get(0)), objects);
    }

    /**
     * The type, the name, then the identifier and the generation of the member that answers. One line per measure
     * follows: its group, its name and its value. A reader ignores the groups that it does not know.
     */
    public static String encode(Statistics statistics) {
        List<String> lines = new ArrayList<>();
        lines.add(ServiceWire.fields(
                statistics.object().type(),
                statistics.object().name(),
                statistics.observer().uuid(),
                statistics.observer().generation()));
        statistics.cluster().forEach((name, value) -> lines.add(ServiceWire.fields(CLUSTER, name, value)));
        statistics.local().forEach((name, value) -> lines.add(ServiceWire.fields(LOCAL, name, value)));
        return String.join("\n", lines);
    }

    public static Statistics statistics(String text) {
        var lines = List.of(text.split("\n", -1));
        var head = required(lines.get(0), 4);
        Map<String, Map<String, Long>> groups = Map.of(CLUSTER, new TreeMap<>(), LOCAL, new TreeMap<>());
        for (String line : lines.subList(1, lines.size())) {
            var fields = required(line, 3);
            var group = groups.get(fields.get(0));
            if (group != null) group.put(fields.get(1), Long.parseLong(fields.get(2)));
        }
        return new Statistics(
                new Ref(head.get(0), head.get(1)),
                new Observation.Target(head.get(2), Long.parseLong(head.get(3))),
                groups.get(CLUSTER),
                groups.get(LOCAL));
    }

    private static List<String> required(String line, int count) {
        var fields = ServiceWire.parse(line);
        if (fields.size() != count || fields.contains(null))
            throw new IllegalArgumentException("Invalid record of an object");
        return fields;
    }
}
