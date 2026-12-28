package io.fginc.legio;

/**
 * Events an {@link EntryListener} will never receive.
 *
 * @param map       the map's name
 * @param partition the partition whose events were lost (keys of other partitions are not affected)
 * @param count     how many, or -1 when unknown (the lost events span a change of primary)
 */
public record EventsLost(String map, int partition, long count) {}
