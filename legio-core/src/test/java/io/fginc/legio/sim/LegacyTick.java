package io.fginc.legio.sim;

import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;

/** Counts the runs of each due time of {@code id}. Serialized in the fixtures of 0.9.0: keep its name and its shape. */
record LegacyTick(String id) implements Mandatum<Integer> {
    @Override
    public Integer call(TaskContext context) {
        long due = context.legio().jobs().status(id).dueMillis();
        return context.<Long, Integer>map("ticks").merge(due, 1, Integer::sum);
    }
}
