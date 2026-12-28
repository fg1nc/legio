package io.fginc.legio.internal.data;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.MapConfig;
import io.fginc.legio.QuorumException;
import io.fginc.legio.QuorumInfo;
import io.fginc.legio.internal.cluster.ClusterView;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.cluster.MembershipListener;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Split-brain protection ({@link MapConfig#minClusterSize()}): whether this member sees enough data
 * members to serve a map's protected operations.
 *
 * <p>What this member sees is its current view: the data members it counts alive or suspected,
 * itself included, the same members the partition table places copies on. No delay is added on
 * top of the view's: a member leaves it once declared dead, after the suspicion timeout, and comes
 * back as soon as it is heard of again. The answer is read again at each call, never cached.
 *
 * <p>The caller checks before routing an operation, and again at each retry; the member that
 * applies it checks under the partition lock. Internal traffic (backups, migrations, hints,
 * repairs, expiry) never asks.
 */
public final class Quorums implements MembershipListener {

    private static final System.Logger LOG = System.getLogger(Quorums.class.getName());

    private final LegioConfig config;
    private final Membership membership;
    private final Function<String, MapConfig> settings;

    /**
     * @param settings the settings of a map by name, as the map service resolves them
     */
    Quorums(LegioConfig config, Membership membership, Function<String, MapConfig> settings) {
        this.config = config;
        this.membership = membership;
        this.settings = settings;
    }

    /** The data members this member sees, itself included. */
    public int dataMembers() {
        return membership.view().dataMembers().size();
    }

    /** Whether this member sees at least the map's minimum cluster size; true for a map without one. */
    public boolean present(String map) {
        int min = settings.apply(map).minClusterSize();
        return min == 0 || dataMembers() >= min;
    }

    /**
     * The refusal of an operation on {@code map}, or {@code null} when it may run: the map does not
     * protect this kind of operation, or this member sees enough data members.
     */
    QuorumException refusal(String map, boolean read) {
        MapConfig c = settings.apply(map);
        int min = c.minClusterSize();
        if (min == 0 || !(read ? c.quorumOn().reads() : c.quorumOn().writes())) {
            return null;
        }
        int seen = dataMembers();
        return seen >= min ? null : new QuorumException(map, min, seen, read);
    }

    /** Throws the {@link #refusal} of an operation on {@code map}, if any. */
    void check(String map, boolean read) {
        QuorumException refusal = refusal(map, read);
        if (refusal != null) {
            throw refusal;
        }
    }

    /** One entry per map name or pattern configured with a minimum cluster size, by name. */
    public List<QuorumInfo> info() {
        int seen = dataMembers();
        List<QuorumInfo> all = new ArrayList<>();
        protectedSettings().forEach((maps, c) -> all.add(new QuorumInfo(maps, c.minClusterSize(), c.quorumOn(), seen)));
        return all;
    }

    /** Logs each protected setting whose quorum this view change lost or regained. */
    @Override
    public void viewChanged(ClusterView previous, ClusterView view) {
        int before = previous.dataMembers().size();
        int after = view.dataMembers().size();
        protectedSettings().forEach((maps, c) -> {
            int min = c.minClusterSize();
            if (before >= min && after < min) {
                LOG.log(
                        System.Logger.Level.WARNING,
                        "Quorum lost for map {0}: this member sees {1} data members, it needs {2};"
                                + " its {3} are refused until members come back",
                        maps,
                        after,
                        min,
                        c.quorumOn().name().toLowerCase(java.util.Locale.ROOT).replace('_', ' '));
            } else if (before < min && after >= min) {
                LOG.log(
                        System.Logger.Level.INFO,
                        "Quorum present for map {0}: this member sees {1} data members, it needs {2}",
                        maps,
                        after,
                        min);
            }
        });
    }

    private Map<String, MapConfig> protectedSettings() {
        Map<String, MapConfig> protectedMaps = new TreeMap<>();
        config.maps().forEach((maps, c) -> {
            if (c.minClusterSize() > 0) {
                protectedMaps.put(maps, c);
            }
        });
        return protectedMaps;
    }
}
