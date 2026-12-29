package io.fginc.legio.compute;

import java.util.ArrayDeque;
import java.util.LinkedHashMap;

/// Round-robin across waiting jobs, FIFO within each job. Local calls, resumed tasks and
/// legacy requests without a job share the null lane. Access under the member's slot lock.
final class JobSlotQueue {
    private final LinkedHashMap<String, ArrayDeque<Runnable>> jobs = new LinkedHashMap<>();

    void add(String job, Runnable granted) {
        jobs.computeIfAbsent(job, ignored -> new ArrayDeque<>()).addLast(granted);
    }

    boolean isEmpty() {
        return jobs.isEmpty();
    }

    Runnable poll() {
        var entry = jobs.pollFirstEntry();
        if (entry == null) return null;
        var queue = entry.getValue();
        Runnable next = queue.removeFirst();
        if (!queue.isEmpty()) jobs.put(entry.getKey(), queue);
        return next;
    }
}
