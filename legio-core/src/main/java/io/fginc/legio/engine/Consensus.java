package io.fginc.legio.engine;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.CpSnapshot;
import io.fginc.legio.Member;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.JournalDisk;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.spi.StateMachine;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/// One consensus service per configured member. Registration precedes join.
/// The service borrows the member's resources and never closes them.
public interface Consensus {
    interface Provider {
        Consensus open(Context context);
    }

    /// The directory is null for volatile members. An empty voter list selects automatic formation.
    record Context(
            int count,
            List<String> voters,
            int snapshotEntries,
            Duration operationTimeout,
            Member self,
            Membership membership,
            Network network,
            ServiceScheduler scheduler,
            Clock clock,
            RandomGenerator random,
            JournalDisk disk,
            Path directory,
            Supplier<String> newId) {
        public Context {
            voters = List.copyOf(voters);
        }
    }

    /// Only members still counted in the local view. A suspected member remains counted.
    /// The storage identity and formation are null until the member advertises them.
    record Participant(Member member, long generation, boolean alive, String storageId, String formation) {}

    interface Membership {
        List<Participant> participants();

        int dataMemberCount();

        List<Member> members();

        void publish(String storageId, String formation);
    }

    /// Only the reserved consensus messages (160 to 169) may be registered or sent.
    interface Network {
        int maxItemBytes();

        <T extends Message> void register(MessageType<T> type, Function<T, Message> handler);

        default <T extends Message> void register(MessageType<T> type) {
            register(type, null);
        }

        CompletableFuture<Message> request(Address to, Message message, Duration timeout);
    }

    io.fginc.legio.spi.ConsensusGroup group(String name, Supplier<StateMachine> stateMachine);
    /// Called only on members configured with a fixed voter set.
    EngineHost.Registry registry(String service);

    List<CpGroupInfo> status();

    List<CpSnapshot.Group> observations();

    void start();

    void stop();
}
