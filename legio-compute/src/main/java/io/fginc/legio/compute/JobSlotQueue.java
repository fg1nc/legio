package io.fginc.legio.compute;

import java.util.ArrayDeque;
import java.util.LinkedHashMap;

/// Round-robin across the lanes that wait, FIFO within each lane. A lane is a job, or all the plain
/// calls of one member. Access under the member's slot lock.
final class JobSlotQueue {
    private final LinkedHashMap<String, ArrayDeque<Runnable>> lanes = new LinkedHashMap<>();

    void add(String lane, Runnable granted) {
        lanes.computeIfAbsent(lane, ignored -> new ArrayDeque<>()).addLast(granted);
    }

    int size() {
        return lanes.values().stream().mapToInt(ArrayDeque::size).sum();
    }

    boolean isEmpty() {
        return lanes.isEmpty();
    }

    Runnable poll() {
        var entry = lanes.pollFirstEntry();
        if (entry == null) return null;
        var queue = entry.getValue();
        Runnable next = queue.removeFirst();
        if (!queue.isEmpty()) lanes.put(entry.getKey(), queue);
        return next;
    }
}
