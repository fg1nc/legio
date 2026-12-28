package io.fginc.legio.offheap;

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The writers of the entries, as small numbers: an entry keeps the number of its writer, not the
 * name. Writers are member ids, so the table stays as small as the number of members the cluster
 * ever had. Thread-safe; numbers start at 0 and are never reused.
 */
final class Names {

    private final ConcurrentHashMap<String, Integer> ids = new ConcurrentHashMap<>();
    private volatile String[] names = new String[16];
    private int count;

    int id(String name) {
        Integer id = ids.get(name);
        return id != null ? id : add(name);
    }

    String name(int id) {
        return names[id];
    }

    private synchronized int add(String name) {
        Integer id = ids.get(name);
        if (id != null) {
            return id;
        }
        String[] current = names;
        if (count == current.length) {
            current = Arrays.copyOf(current, count * 2);
        }
        current[count] = name;
        // Publish the array before the id: a reader that finds the id finds the name.
        names = current;
        ids.put(name, count);
        return count++;
    }
}
