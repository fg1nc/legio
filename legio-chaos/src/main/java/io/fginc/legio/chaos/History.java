package io.fginc.legio.chaos;

import java.util.*;

/**
 * History of one sequential writer per register, checked once the cluster has converged. An
 * unacknowledged PUT may still have taken effect. Shared with the release load bench
 * ({@code legio-stress}).
 */
public final class History {
    /** One request: a write of {@code value}, or a read that returned it ({@code null}: absent). */
    public record Event(String key, String value, boolean write, boolean success) {}

    /** Counts of one history; {@link #valid()} when no acknowledged write is missing or contradicted. */
    public record Report(
            int acknowledged, int reads, int errors, int lost, int unverified, int invented, int regressions) {
        /** At least one acknowledged write and one read, and no lost, unverified, invented or regressed value. */
        public boolean valid() {
            return acknowledged > 0 && reads > 0 && lost + unverified + invented + regressions == 0;
        }
    }

    private final List<Event> events = new ArrayList<>();

    /** An empty history. */
    public History() {}

    /** The events recorded so far, in order. */
    public List<Event> events() {
        return List.copyOf(events);
    }

    /** Records an event; one writer at a time. */
    public void add(Event event) {
        events.add(event);
    }

    /** Checks the whole history: call after the final reads of the acknowledged keys. */
    public Report check() {
        Map<String, List<String>> attempted = new HashMap<>();
        Map<String, Integer> seen = new HashMap<>();
        Map<String, Integer> required = new HashMap<>();
        Map<String, Integer> last = new HashMap<>();
        int acknowledged = 0, reads = 0, errors = 0, invented = 0, regressions = 0;
        for (Event e : events) {
            var values = attempted.computeIfAbsent(e.key(), ignored -> new ArrayList<>());
            if (!e.success()) errors++;
            // An unavailable or stale pre-write observation cannot prove a final loss.
            if (!e.success() || e.write()) last.remove(e.key());
            if (e.write()) {
                values.add(e.value());
                if (e.success()) {
                    acknowledged++;
                    required.put(e.key(), values.size());
                }
            } else if (e.success()) {
                reads++;
                int version = e.value() == null ? 0 : values.indexOf(e.value()) + 1;
                if (version == 0 && e.value() != null) invented++;
                else if (version < seen.getOrDefault(e.key(), 0)) regressions++;
                seen.merge(e.key(), version, Math::max);
                last.put(e.key(), version);
            }
        }
        int lost = (int) required.entrySet().stream()
                .filter(e -> last.containsKey(e.getKey()) && last.get(e.getKey()) < e.getValue())
                .count();
        int unverified = (int)
                required.keySet().stream().filter(k -> !last.containsKey(k)).count();
        return new Report(acknowledged, reads, errors, lost, unverified, invented, regressions);
    }
}
