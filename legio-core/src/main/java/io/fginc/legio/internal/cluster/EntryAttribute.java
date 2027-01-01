package io.fginc.legio.internal.cluster;

import java.util.Optional;

/**
 * The reserved attribute that tells how a member entered its cluster: the process of a member that was
 * there before it, or its own when none answered and it started alone. Published once, when it joins;
 * absent while it joins.
 *
 * <p>A member met for the first time arrives empty when it entered through a member of this side. One
 * that entered elsewhere was in service in another cluster: it may hold entries this side lacks.
 */
public final class EntryAttribute {

    /** Not counted in {@link MemberRecord#MAX_ATTRIBUTES}. */
    static final String KEY = "legio.cluster.entry";

    private EntryAttribute() {}

    /** The process the member entered through, named as {@link #process} does; empty while it joins. */
    public static Optional<String> of(MemberRecord record) {
        return Optional.ofNullable(record.attributes().get(KEY));
    }

    /** Names the process behind a record: a member that restarts with its identity gets another name. */
    public static String process(MemberRecord record) {
        return Majority.process(record);
    }

    /** Whether {@code later} names a later process of the same member as {@code earlier}. */
    public static boolean restarted(String earlier, String later) {
        int generation = earlier.indexOf('.') + 1;
        if (!later.startsWith(earlier.substring(0, generation))) {
            return false;
        }
        int longer = later.length() - earlier.length();
        return longer != 0 ? longer > 0 : later.compareTo(earlier) > 0;
    }
}
