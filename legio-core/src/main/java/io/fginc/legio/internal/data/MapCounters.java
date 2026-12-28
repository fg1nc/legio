package io.fginc.legio.internal.data;

import java.util.concurrent.atomic.LongAdder;

/** Operation counters of one map on this member, counted where the operations execute. */
final class MapCounters {
    final LongAdder hits = new LongAdder();
    final LongAdder misses = new LongAdder();
    final LongAdder puts = new LongAdder();
    final LongAdder removals = new LongAdder();
    final LongAdder expirations = new LongAdder();
    final LongAdder evictions = new LongAdder();
    final LongAdder processed = new LongAdder();
    final LongAdder events = new LongAdder();
}
