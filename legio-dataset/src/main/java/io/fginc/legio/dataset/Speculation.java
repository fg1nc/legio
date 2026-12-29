package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.AdaptiveExecution;
import java.util.ArrayList;
import java.util.List;

/**
 * Which tasks of a round are late enough to be started again elsewhere: once
 * {@link AdaptiveExecution#speculationQuantile()} of the round's units are done, a task running for
 * more than {@link AdaptiveExecution#speculationMultiplier()} times the median time of the tasks that
 * answered, and more than {@link AdaptiveExecution#speculationMinDelay()}, is late. A task is copied
 * at most once, and a copy is never copied.
 */
final class Speculation {

    private Speculation() {}

    /**
     * A task of the round, as the coordinator sees it.
     *
     * @param started  millis when it was sent
     * @param finished millis of its answer, or -1 while it runs
     * @param copy     whether it is itself a copy of a late task
     * @param copied   whether a copy of it was already started
     */
    record Task(long started, long finished, boolean copy, boolean copied) {}

    /** Count only outstanding copies. A late original still occupies its own ordinary slot. */
    static int availableCopies(List<Task> tasks, int limit) {
        for (Task task : tasks) {
            if (task.copy() && task.finished() < 0) limit--;
        }
        return Math.max(0, limit);
    }

    /** The indexes in {@code tasks} of the tasks to copy now. */
    static List<Integer> late(List<Task> tasks, int unitsDone, int units, long now, AdaptiveExecution settings) {
        List<Integer> late = new ArrayList<>();
        if (!settings.speculation() || units == 0 || unitsDone >= units) {
            return late;
        }
        if (unitsDone < settings.speculationQuantile() * units) {
            return late;
        }
        List<Long> times = new ArrayList<>();
        for (Task t : tasks) {
            if (t.finished() >= 0) {
                times.add(t.finished() - t.started());
            }
        }
        if (times.isEmpty()) {
            return late;
        }
        times.sort(null);
        double median = (times.get((times.size() - 1) / 2) + times.get(times.size() / 2)) / 2.0;
        double threshold =
                Math.max(settings.speculationMinDelay().toMillis(), settings.speculationMultiplier() * median);
        for (int i = 0; i < tasks.size(); i++) {
            Task t = tasks.get(i);
            if (t.finished() < 0 && !t.copy() && !t.copied() && now - t.started() > threshold) {
                late.add(i);
            }
        }
        return late;
    }
}
