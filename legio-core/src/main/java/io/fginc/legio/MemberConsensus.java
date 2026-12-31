package io.fginc.legio;

import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.spi.ConsensusGroup;
import io.fginc.legio.spi.ObjectFamily;
import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/// Optional CP primitives for one member. Register identical state machines on every
/// participant before the member joins. Binding must not open sessions or start timers.
public interface MemberConsensus {
    void bind(
            MemberContext member,
            BiFunction<String, Supplier<StateMachine>, ConsensusGroup> groups,
            Duration sessionTtl,
            Duration operationTimeout,
            LongSupplier random);

    FencedLock lock(String name);

    CpAtomicLong atomicLong(String name);

    CpSemaphore semaphore(String name);

    LegioReference<String> atomicReference(String name);

    LegioCountDownLatch countDownLatch(String name);

    <K, V> CpMap<K, V> map(String name);

    Coordination openSession(Duration lease);

    /// The types of objects that the CP members keep, once bound.
    default List<ObjectFamily> objects() {
        return List.of();
    }

    void close();
}
