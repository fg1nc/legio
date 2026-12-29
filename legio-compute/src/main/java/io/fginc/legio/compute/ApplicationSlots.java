package io.fginc.legio.compute;

import io.fginc.legio.compute.protocol.ComputeScheduling;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;

/// Called under the slot lock. Reserve before handing a callback to the scheduler.
/// Only waiting applications participate in selection, regardless of the number of tasks.
final class ApplicationSlots {
    private final int limit;
    private final int grantsPerBoost;
    private final Map<String, Lane> callers = new HashMap<>();
    private final Lane fallback;
    private final LinkedHashSet<Lane> waiting = new LinkedHashSet<>();
    private long grants;
    private int active;

    ApplicationSlots(int limit, ComputeScheduling policy) {
        this.limit = limit;
        grantsPerBoost = policy.grantsPerBoost();
        fallback = new Lane(0, limit);
        var lanes = new HashMap<String, Lane>();
        policy.applications().forEach((name, rule) -> lanes.put(name, new Lane(rule.priority(), rule.slots())));
        policy.callers().forEach((id, name) -> callers.put(id, lanes.get(name)));
    }

    /** Whether a task paid by {@code caller} would start at once. */
    boolean available(String caller) {
        return active < limit && callers.getOrDefault(caller, fallback).hasRoom();
    }

    int waitingTasks() {
        return waiting.stream().mapToInt(lane -> lane.jobs.size()).sum();
    }

    Runnable acquire(String caller, String job, Runnable granted) {
        Lane lane = callers.getOrDefault(caller, fallback);
        // Any existing waiter must be quota-blocked if the member has spare capacity.
        if (available(caller)) {
            reserve(lane);
            return granted;
        }
        if (waiting.add(lane)) lane.since = grants;
        lane.jobs.add(job, granted);
        return null;
    }

    Runnable release(String caller) {
        callers.getOrDefault(caller, fallback).active--;
        active--;
        Lane selected = null;
        long best = Long.MIN_VALUE;
        for (Lane lane : waiting) {
            if (!lane.hasRoom()) continue;
            long score = lane.priority + (grants - lane.since) / grantsPerBoost;
            if (score > best) {
                best = score;
                selected = lane;
            }
        }
        if (selected == null) return null;
        waiting.remove(selected);
        reserve(selected);
        Runnable next = selected.jobs.poll();
        if (!selected.jobs.isEmpty()) {
            selected.since = grants;
            waiting.add(selected);
        }
        return next;
    }

    private void reserve(Lane lane) {
        lane.active++;
        active++;
        grants++;
    }

    private static final class Lane {
        final int priority;
        final int quota;
        final JobSlotQueue jobs = new JobSlotQueue();
        long since;
        int active;

        Lane(int priority, int quota) {
            this.priority = priority;
            this.quota = quota;
        }

        boolean hasRoom() {
            return active < quota;
        }
    }
}
