package io.fginc.legio.internal.data;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.MapConfig;
import io.fginc.legio.MapStoreConfig;
import io.fginc.legio.internal.partition.Conflicts;
import io.fginc.legio.internal.partition.Floors;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ConflictResolver;
import io.fginc.legio.spi.Versioned;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Settles two copies of an entry with the map's {@link ConflictResolver}, for the maps that have
 * one; the others keep "the latest write wins" at each call site, untouched.
 *
 * <p>The rule, applied the same way on every member so that the copies converge whatever the order
 * they meet in:
 * <ol>
 *   <li>the same write (timestamp and writer) on both sides: its removal marker if one is (an
 *       expiry), else the copy as it is when the bytes are equal, else the resolver (two merges
 *       dated by the same latest write);</li>
 *   <li>two removals: the latest; a removal and a live value: the live value;</li>
 *   <li>equal bytes: the latest version;</li>
 *   <li>else the resolver, given the older version first (by timestamp, writer, then bytes). A
 *       result equal to one value keeps that version; a new value takes the newer one's version
 *       and expiry. A resolver that throws, or a value that cannot be read, keeps the newer one.</li>
 * </ol>
 * A reserved map can have a simpler rule, a {@link Maps.Precedence}: one of the two versions, as it is.
 *
 * <p>When the kept version changes this copy and the map writes behind to a store, it is queued, unless it is
 * dated by a transient write ({@link StoreMarks}).
 */
final class ConflictResolution implements Conflicts {

    private static final System.Logger LOG = System.getLogger(ConflictResolution.class.getName());

    private final Function<String, MapConfig> settings;
    private final WriteBehind writeBehind;
    private final Clock clock;
    private final HybridClock hybridClock;
    private final Supplier<String> self;
    private final Floors floors;
    /** Whether the configuration names any resolver: when not, every map keeps the latest write. */
    private final boolean any;

    /** The rules of the reserved maps that have one. */
    private final Map<String, Maps.Precedence> rules = new ConcurrentHashMap<>();

    private volatile Maps.Resolvers runtime;

    /**
     * @param hybridClock dates the write-behind queue entries of merged values
     * @param self        this member's id, the writer of those entries
     * @param floors      the destroyed maps: their entries are not merged with later ones
     */
    ConflictResolution(
            LegioConfig config,
            Function<String, MapConfig> settings,
            WriteBehind writeBehind,
            Clock clock,
            HybridClock hybridClock,
            Supplier<String> self,
            Floors floors) {
        this.floors = floors;
        this.settings = settings;
        this.writeBehind = writeBehind;
        this.clock = clock;
        this.hybridClock = hybridClock;
        this.self = self;
        this.any = config.maps().values().stream().anyMatch(c -> !ConflictResolver.isLatestWins(c.conflictResolver()));
    }

    /** Installs the runtime that runs the resolvers; set once, before the node starts. */
    void runWith(Maps.Resolvers resolvers) {
        if (this.runtime != null) {
            throw new IllegalStateException("The conflict resolver runtime is already set");
        }
        this.runtime = resolvers;
    }

    /** Settles the copies of {@code map} with {@code rule}; before the node starts. */
    void settleWith(String map, Maps.Precedence rule) {
        rules.put(map, rule);
    }

    @Override
    public boolean resolves(String map) {
        return rules.containsKey(map)
                || any && !ConflictResolver.isLatestWins(settings.apply(map).conflictResolver());
    }

    @Override
    public Versioned resolve(int partition, String map, byte[] key, Versioned current, Versioned incoming) {
        if (floors.cover(partition, map, key, incoming)) return current;
        Versioned kept = settle(map, key, current, incoming);
        if (current != null
                && kept != current
                && !kept.removed()
                && !StoreMarks.isTransient(kept)
                && writesBehind(map)) {
            // dated now: it must supersede the queue entries the copies bring, stored or not
            writeBehind.enqueue(
                    partition,
                    map,
                    key,
                    new Versioned(kept.value(), hybridClock.now(), self.get(), kept.expiry()),
                    clock.millis());
        }
        return kept;
    }

    private boolean writesBehind(String map) {
        MapStoreConfig store = settings.apply(map).store();
        return store != null && store.writeBehind();
    }

    private Versioned settle(String map, byte[] key, Versioned current, Versioned incoming) {
        Maps.Precedence rule = rules.get(map);
        if (rule != null && current != null) return settle(map, rule, current, incoming);
        if (current == null) {
            return incoming;
        }
        boolean sameWrite =
                current.timestamp() == incoming.timestamp() && current.writer().equals(incoming.writer());
        if (sameWrite && current.removed() != incoming.removed()) {
            return current.removed() ? current : incoming; // the expiry of that write
        }
        if (current.removed() || incoming.removed()) {
            if (current.removed() && incoming.removed()) {
                return incoming.supersedes(current) ? incoming : current;
            }
            return current.removed() ? incoming : current;
        }
        if (Arrays.equals(current.value(), incoming.value())) {
            return incoming.supersedes(current) ? incoming : current;
        }
        boolean incomingNewer = incoming.supersedes(current)
                || (sameWrite && Arrays.compareUnsigned(incoming.value(), current.value()) > 0);
        Versioned older = incomingNewer ? current : incoming;
        Versioned newer = incomingNewer ? incoming : current;
        byte[] value;
        try {
            Maps.Resolvers resolvers = runtime;
            if (resolvers == null) {
                return newer;
            }
            value = resolvers.resolve(map, key, StoreMarks.unmarked(older), StoreMarks.unmarked(newer));
        } catch (Exception | LinkageError e) {
            LOG.log(
                    System.Logger.Level.WARNING,
                    () -> "Conflict resolver of map " + map + " failed, the latest write wins: " + e);
            return newer;
        }
        if (value == older.value()) {
            return older;
        }
        if (value == newer.value()) {
            return newer;
        }
        return new Versioned(value, newer.timestamp(), newer.writer(), newer.expiry());
    }

    private static Versioned settle(String map, Maps.Precedence rule, Versioned current, Versioned incoming) {
        if (!current.removed() && !incoming.removed() && !Arrays.equals(current.value(), incoming.value())) {
            try {
                int order = rule.compare(current.value(), incoming.value());
                if (order != 0) return order > 0 ? current : incoming;
            } catch (RuntimeException | LinkageError e) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        () -> "Cannot compare two copies of map " + map + ", the latest write wins: " + e);
            }
        }
        if (incoming.supersedes(current)) return incoming;
        if (current.supersedes(incoming)) return current;
        // The same write: its removal if one is, else any choice every member shares.
        if (current.removed() || incoming.removed()) return current.removed() ? current : incoming;
        return Arrays.compareUnsigned(incoming.value(), current.value()) > 0 ? incoming : current;
    }
}
