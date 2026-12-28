package io.fginc.legio.internal.node;

import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Consensus;
import io.fginc.legio.internal.cluster.CpAttribute;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/// The consensus provider can advertise its identity, observe membership and use its own RPCs.
final class ConsensusHost implements Consensus.Membership, Consensus.Network {
    private final Membership membership;
    private final Messenger messenger;
    private final Set<Class<?>> types = new HashSet<>();

    ConsensusHost(Membership membership, Messenger messenger) {
        this.membership = membership;
        this.messenger = messenger;
    }

    static Consensus.Provider provider() {
        try {
            var providers = ServiceLoader.load(Consensus.Provider.class, Consensus.class.getClassLoader()).stream()
                    .iterator();
            if (!providers.hasNext()) throw new LegioException("CP membership requires legio-raft on this member");
            var provider = providers.next();
            if (providers.hasNext()) throw new LegioException("Multiple consensus providers on this member");
            return provider.get();
        } catch (ServiceConfigurationError | LinkageError failure) {
            throw new LegioException("Cannot load consensus provider from legio-raft", failure);
        }
    }

    @Override
    public List<Consensus.Participant> participants() {
        var view = membership.view();
        return membership.records().stream()
                .filter(r -> r.state().counted() && view.contains(r.uuid()))
                .map(r -> {
                    var cp = CpAttribute.of(r).orElse(null);
                    return new Consensus.Participant(
                            r.member(),
                            r.generation(),
                            r.state() == MemberState.ALIVE,
                            cp == null ? null : cp.raftId(),
                            cp == null ? null : cp.boot());
                })
                .toList();
    }

    @Override
    public int dataMemberCount() {
        return membership.view().dataMembers().size();
    }

    @Override
    public List<Member> members() {
        return membership.view().members();
    }

    @Override
    public void publish(String storageId, String formation) {
        membership.setCpAttribute(new CpAttribute(storageId, formation));
    }

    @Override
    public int maxItemBytes() {
        return messenger.maxItemBytes();
    }

    @Override
    public <T extends Message> void register(MessageType<T> type, Function<T, Message> handler) {
        if (type.id() < 160 || type.id() > 169)
            throw new IllegalArgumentException("Invalid consensus message id " + type.id());
        if (handler == null) messenger.register(type);
        else messenger.register(type, handler::apply);
        types.add(type.type());
    }

    @Override
    public CompletableFuture<Message> request(Address to, Message message, Duration timeout) {
        if (!types.contains(message.getClass())) throw new IllegalArgumentException("Unregistered consensus message");
        return messenger.request(to, message, timeout);
    }
}
