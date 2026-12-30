package io.fginc.legio.cp;

import io.fginc.legio.CpAtomicLong;
import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.CpMap;
import io.fginc.legio.CpSemaphore;
import io.fginc.legio.CpSnapshot;
import io.fginc.legio.FencedLock;
import io.fginc.legio.MemberConsensus;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.spi.ConsensusGroup;
import io.fginc.legio.spi.StateMachine;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/// One provider per member. Replicas register before join, clients open sessions on demand.
public final class ConsensusProvider implements MemberConsensus {
    private final Set<MemberSession> sessions = ConcurrentHashMap.newKeySet();
    private MemberContext member;
    private Supplier<CpStructures> clients;
    private CpStructures shared;
    private CpMaps maps;
    private boolean closed;

    @Override
    public void bind(
            MemberContext member,
            BiFunction<String, Supplier<StateMachine>, ConsensusGroup> groups,
            Duration sessionTtl,
            Duration operationTimeout,
            LongSupplier random) {
        this.member = member;
        var structures = groups.apply(CpStructures.GROUP, new LockMonitor());
        clients = () ->
                new CpStructures(structures, member.scheduler(), member.clock(), sessionTtl, operationTimeout, random);
        maps = new CpMaps(
                groups.apply(CpMaps.GROUP, CpMaps::stateMachine),
                member.scheduler(),
                member.clock(),
                operationTimeout,
                member::newId);
    }

    private static final class LockMonitor implements CpSnapshot.Monitor {
        @Override
        public StateMachine get() {
            return CpStructures.stateMachine();
        }

        @Override
        public CpSnapshot.Group sample(CpGroupInfo info, StateMachine state) {
            var locks = (CpStructuresStateMachine) state;
            return new CpSnapshot.Group(
                    info,
                    CpSnapshot.Contact.RECENT,
                    locks == null ? 0 : locks.heldCount(),
                    locks == null ? List.of() : locks.heldLocks());
        }
    }

    private synchronized CpStructures structures() {
        if (closed) throw new IllegalStateException("CP unavailable");
        if (shared == null) shared = clients.get();
        return shared;
    }

    @Override
    public FencedLock lock(String name) {
        return new SessionLock(name, structures());
    }

    @Override
    public CpSemaphore semaphore(String name) {
        return new SessionSemaphore(name, structures());
    }

    @Override
    public CpAtomicLong atomicLong(String name) {
        return new AtomicCounter(name, structures());
    }

    @Override
    public LegioReference<String> atomicReference(String name) {
        return new RaftReference(name, structures());
    }

    @Override
    public LegioCountDownLatch countDownLatch(String name) {
        return new RaftCountDownLatch(name, structures());
    }

    @Override
    public <K, V> CpMap<K, V> map(String name) {
        return new TransactionalMap<>(name, maps, member.serializer());
    }

    @Override
    public synchronized Coordination openSession(Duration lease) {
        long millis = Coordination.leaseMillis(lease);
        if (closed) throw new IllegalStateException("CP unavailable");
        var session = new MemberSession(this, member, clients.get(), millis, sessions);
        sessions.add(session);
        return session;
    }

    @Override
    public void close() {
        CpStructures open;
        synchronized (this) {
            closed = true;
            open = shared;
        }
        for (var session : List.copyOf(sessions)) session.close();
        if (open != null) open.close();
    }
}
