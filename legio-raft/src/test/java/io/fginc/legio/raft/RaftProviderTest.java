package io.fginc.legio.raft;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.Member;
import io.fginc.legio.engine.Consensus;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class RaftProviderTest {
    private static final class BeforeJoin implements Consensus.Network {
        final Set<Integer> registered = new HashSet<>();
        final Set<Integer> requests = new HashSet<>();

        @Override
        public int maxItemBytes() {
            return 1 << 20;
        }

        @Override
        public <T extends Message> void register(MessageType<T> type, Function<T, Message> handler) {
            assertTrue(registered.add(type.id()));
            if (handler != null) requests.add(type.id());
        }

        @Override
        public CompletableFuture<Message> request(Address to, Message message, Duration timeout) {
            throw new AssertionError("Traffic before join");
        }
    }

    private static Consensus open(List<String> voters) {
        var network = new BeforeJoin();
        var service = new RaftProvider()
                .open(new Consensus.Context(
                        3,
                        voters,
                        128,
                        Duration.ofSeconds(2),
                        new Member("A", "localhost", 5701, false),
                        null,
                        network,
                        null,
                        null,
                        null,
                        null,
                        null,
                        () -> "storage-A"));
        assertEquals(Set.of(160, 161, 162, 163, 164, 165, 166, 167, 168, 169), network.registered);
        assertEquals(Set.of(160, 162, 164, 166, 167, 169), network.requests);
        return service;
    }

    @Test
    void automaticFormationHasNoEngineRegistry() {
        var service = open(List.of());
        assertEquals(
                List.of("metadata"),
                service.status().stream().map(CpGroupInfo::name).toList());
        assertThrows(IllegalStateException.class, () -> service.registry("stream@1"));
        service.stop();
    }

    @Test
    void fixedVotersHaveTheRegistryBeforeJoinWithoutEnginesOrUserStructures() {
        var service = open(List.of("A", "B", "D"));
        assertEquals(
                List.of("legio.engines", "metadata"),
                service.status().stream().map(CpGroupInfo::name).toList());
        assertNotNull(service.registry("dataset@1"));
        service.stop();
    }
}
