package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.internal.cluster.ClusterMessages.Ping;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

class SimulatedServiceTest {
    private static final Capability ECHO = new Capability("test.echo", 1);
    private static final Capability READER = new Capability("test.echo.reader", 2);
    private static final Duration WAIT = Duration.ofSeconds(15);

    @Test
    void delayedAdvertisementCannotRestoreARestartedProcessOrMoveData() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .node("node-2", c -> c.liteMember(true).service(ECHO)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    var directory = a.node().services();
                    sim.awaitMembers(2, a, b);
                    sim.await("echo ready", () -> !directory.targets(ECHO).isEmpty(), WAIT);
                    var first = directory.targets(ECHO, Set.of(READER)).getFirst();
                    MemberRecord old = self(b);
                    assertEquals(first.generation(), old.generation());
                    assertEquals(b.member().uuid(), first.uuid());
                    byte[] data = {0, 3, -1};
                    assertArrayEquals(data, sim.result(directory.request(first, "echo", data), WAIT));
                    a.map("orders").put("A", "value");
                    b.crash();
                    var back = sim.start(b.host());
                    sim.awaitMembers(2, a, back);
                    sim.await(
                            "new echo generation",
                            () -> directory.targets(ECHO).stream()
                                    .anyMatch(
                                            t -> t.uuid().equals(first.uuid()) && t.generation() > first.generation()),
                            WAIT);
                    var current = directory.targets(ECHO).getFirst();

                    // A probe after the restart carries a stale record, as in delayed gossip.
                    var late = new Ping(self(back), a.member().uuid(), List.of(old));
                    sim.result(back.node().messenger().request(a.member().address(), late), WAIT);
                    assertEquals(List.of(current), directory.targets(ECHO, Set.of(READER)));
                    var refusal = assertThrows(
                            CompletionException.class, () -> sim.result(directory.request(first, "count", data), WAIT));
                    assertInstanceOf(ServiceDirectory.Refused.class, refusal.getCause());
                    assertEquals(1, sim.result(directory.request(current, "count", data), WAIT)[0]);
                    assertEquals("value", a.map("orders").get("A"));
                    var table = a.node().partitions().table();
                    for (int p = 0; p < table.partitionCount(); p++) assertEquals(a.member(), table.primary(p));
                });
    }

    @Test
    void allRequiredServicesAndConnectorsMustBelongToOneProcess() {
        var files = io.fginc.legio.files.api.LegioFiles.SERVICE;
        Seeds.check(
                builder -> builder.mapsOnly()
                        .node("node-2", c -> c.liteMember(true).service(ECHO))
                        .node("node-3", c -> c.liteMember(true).service(files))
                        .node("node-4", c -> c.liteMember(true).service(ECHO).service(files)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    var c = sim.start();
                    sim.awaitMembers(3, a, b, c);
                    var directory = a.node().services();
                    var required = Set.of(READER, files);
                    sim.await(
                            "individual advertisements",
                            () -> directory.targets(ECHO, Set.of(READER)).size() == 1
                                    && directory.targets(files).size() == 1,
                            WAIT);
                    assertTrue(directory.targets(ECHO, required).isEmpty());
                    assertTrue(directory.targets(files, Set.of(READER)).isEmpty());
                    var d = sim.start();
                    sim.awaitMembers(4, a, b, c, d);
                    sim.await(
                            "combined advertisement",
                            () -> !directory.targets(ECHO, required).isEmpty(),
                            WAIT);
                    assertEquals(
                            List.of(d.member().uuid()),
                            directory.targets(ECHO, required).stream()
                                    .map(ServiceDirectory.Target::uuid)
                                    .toList());
                    assertTrue(directory
                            .targets(ECHO, Set.of(files, new Capability(READER.name(), 1)))
                            .isEmpty());
                    d.crash();
                    sim.awaitMembers(3, a, b, c);
                    assertTrue(directory.targets(ECHO, required).isEmpty());
                    assertEquals(1, directory.targets(ECHO).size());
                });
    }

    private static MemberRecord self(SimNode node) {
        return node.membership().records().stream()
                .filter(r -> r.uuid().equals(node.member().uuid()))
                .findFirst()
                .orElseThrow();
    }
}
