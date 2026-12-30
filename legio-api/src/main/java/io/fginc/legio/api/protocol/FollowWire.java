package io.fginc.legio.api.protocol;

import io.fginc.legio.api.MapFollower;
import java.util.List;

/**
 * The calls to a {@link MapFollower}, one per line in the stream {@code /events/follow/<map>}: the name of the
 * call, then its arguments, as {@link ServiceWire#fields}. The end of a follower has no line: the stream ends.
 */
public final class FollowWire {
    private static final String ENTRY = "ENTRY";
    private static final String REMOVED = "REMOVED";
    private static final String STALE = "STALE";
    private static final String LOADED = "LOADED";
    private static final String UNREADABLE = "UNREADABLE";

    private FollowWire() {}

    public static String entry(int partition, String key, String value) {
        return ServiceWire.fields(ENTRY, partition, key, value);
    }

    public static String removed(int partition, String key) {
        return ServiceWire.fields(REMOVED, partition, key);
    }

    public static String stale(int partition) {
        return ServiceWire.fields(STALE, partition);
    }

    public static String loaded(int partition, int remaining) {
        return ServiceWire.fields(LOADED, partition, remaining);
    }

    public static String unreadable(int partition) {
        return ServiceWire.fields(UNREADABLE, partition);
    }

    /**
     * The call a line stands for, still to make.
     *
     * @throws IllegalArgumentException if the line is none
     */
    public static Runnable read(String line, MapFollower<String, String> follower) {
        List<String> fields = ServiceWire.parse(line);
        if (fields.size() < 2 || fields.contains(null)) throw invalid();
        int partition = Integer.parseInt(fields.get(1));
        return switch (fields.get(0) + "/" + fields.size()) {
            case ENTRY + "/4" -> () -> follower.onEntry(partition, fields.get(2), fields.get(3));
            case REMOVED + "/3" -> () -> follower.onRemoved(partition, fields.get(2));
            case STALE + "/2" -> () -> follower.onStale(partition);
            case LOADED + "/3" -> {
                int remaining = Integer.parseInt(fields.get(2));
                yield () -> follower.onLoaded(partition, remaining);
            }
            case UNREADABLE + "/2" -> () -> follower.onUnreadable(partition);
            default -> throw invalid();
        };
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid line in a followed map");
    }
}
