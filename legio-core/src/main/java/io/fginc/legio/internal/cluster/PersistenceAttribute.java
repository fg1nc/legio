package io.fginc.legio.internal.cluster;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The reserved member attributes of a member that keeps persistent maps, gossiped with its
 * {@link MemberRecord} like its topology.
 *
 * <ul>
 *   <li>{@link #KEY}: where the member is in its restart. {@code recovering:<millis>} while it waits
 *       for the members it ran with, {@code <millis>} being when it last recorded itself alive
 *       before this start (0: unknown); {@code waiting:<millis>:<since>:<founded>} once it holds
 *       copies, {@code since} being when it did, while the persistent maps wait for the other
 *       members; {@code running:<millis>:<since>:<founded>} once they are served, {@code founded}
 *       being when these maps started empty (0: they come from a disk). Each followed by {@code :lost=} and the
 *       {@linkplain Loss losses} this member knows, when some partitions lost all their copies.</li>
 *   <li>{@link #ACCEPT_KEY}: the {@linkplain Loss#detection() detections} an operator accepted,
 *       separated by commas.</li>
 * </ul>
 */
public final class PersistenceAttribute {

    /** Key of the restart state; applications cannot publish it. */
    public static final String KEY = "legio.persistence";

    /** Key of an operator's acceptance of lost partitions; applications cannot publish it. */
    public static final String ACCEPT_KEY = "legio.persistence.accept";

    private static final String RECOVERING = "recovering:";
    private static final String RUNNING = "running:";
    private static final String WAITING = "waiting:";
    private static final String LOST = ":lost=";

    private PersistenceAttribute() {}

    /** Where a member is in its restart, as it publishes it. */
    public sealed interface State {

        /** When the member was last alive before this start; 0 when unknown. */
        long lastAlive();

        /** The partitions it refuses, or will once it serves, because all their copies are lost. */
        List<Loss> losses();
    }

    /** Waits for the members it ran with. */
    public record Recovering(long lastAlive, List<Loss> losses) implements State {
        public Recovering {
            losses = List.copyOf(losses);
        }

        public Recovering(long lastAlive) {
            this(lastAlive, List.of());
        }
    }

    /**
     * Holds copies since {@code since}; {@code lastAlive} as when it was recovering. {@code
     * serving}: serves the persistent maps (otherwise it waits for the other members of a cluster
     * that restarts whole). {@code founded}: when the persistent maps it serves started empty, 0 when they come
     * from the disk of a member.
     */
    public record Running(boolean serving, List<Loss> losses, long lastAlive, long since, long founded)
            implements State {
        public Running {
            losses = List.copyOf(losses);
        }
    }

    public static String encode(State state) {
        return switch (state) {
            case Recovering r -> RECOVERING + r.lastAlive() + lost(r);
            case Running r ->
                (r.serving() ? RUNNING : WAITING) + r.lastAlive() + ":" + r.since() + ":" + r.founded() + lost(r);
        };
    }

    private static String lost(State state) {
        return state.losses().isEmpty() ? "" : LOST + Loss.encode(state.losses());
    }

    /** The state a member publishes; empty when it keeps no persistent map, or for a value this version cannot read. */
    public static Optional<State> of(Map<String, String> attributes) {
        String value = attributes.get(KEY);
        if (value == null) {
            return Optional.empty();
        }
        try {
            int lost = value.indexOf(LOST);
            List<Loss> losses = lost < 0 ? List.of() : Loss.decode(value.substring(lost + LOST.length()));
            value = lost < 0 ? value : value.substring(0, lost);
            boolean serving = value.startsWith(RUNNING);
            if (serving || value.startsWith(WAITING)) {
                String[] times =
                        value.substring((serving ? RUNNING : WAITING).length()).split(":");
                return times.length == 3
                        ? Optional.of(new Running(
                                serving,
                                losses,
                                Long.parseLong(times[0]),
                                Long.parseLong(times[1]),
                                Long.parseLong(times[2])))
                        : Optional.empty();
            }
            if (value.startsWith(RECOVERING)) {
                return Optional.of(new Recovering(Long.parseLong(value.substring(RECOVERING.length())), losses));
            }
        } catch (IllegalArgumentException malformed) {
            return Optional.empty();
        }
        return Optional.empty();
    }

    /** Whether {@code key} is one of these reserved attributes. */
    public static boolean reserved(String key) {
        return KEY.equals(key) || ACCEPT_KEY.equals(key);
    }
}
