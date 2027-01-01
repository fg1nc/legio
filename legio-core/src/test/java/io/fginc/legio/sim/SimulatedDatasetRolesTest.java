package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.Datasets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SimulatedDatasetRolesTest {
    @Test
    void countOnALiteWorkerReadsOnlyTheStorageMembersAndSurvivesItsDeparture() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .nodes(c -> c.partitionCount(7))
                        .node("node-3", c -> c.liteMember(true).service(Datasets.SERVICE))
                        .node("node-4", c -> c.liteMember(true).service(ClusterExecutor.SERVICE)),
                sim -> {
                    var a = sim.start();
                    var b = sim.start();
                    sim.awaitMembers(2, a, b);
                    var map = a.<String, String>map("prices");
                    map.put("apple", "3");
                    assertThrows(LegioException.class, () -> a.datasets());
                    assertThrows(LegioException.class, b::executor);
                    var c = sim.start();
                    var d = sim.start();
                    sim.awaitMembers(4, a, b, c, d);
                    var directory = a.node().services();
                    var timeout = Duration.ofSeconds(60);
                    var client = new io.fginc.legio.dataset.client.DatasetClient(directory);
                    sim.await(
                            "ready engines",
                            () -> directory.targets(ClusterExecutor.SERVICE).size() == 2
                                    && directory.targets(Datasets.SERVICE).size() == 1,
                            timeout);
                    assertEquals(
                            c.member().uuid(),
                            directory.targets(Datasets.SERVICE).getFirst().uuid());
                    assertThrows(LegioException.class, () -> d.datasets());
                    var table = a.node().partitions().table();
                    for (int p = 0; p < table.partitionCount(); p++)
                        assertTrue(Set.of(a.member(), b.member()).contains(table.primary(p)));
                    assertEquals(1L, sim.result(c.datasets().fromMap("prices").countAsync(), timeout));
                    assertEquals(1L, sim.result(client.count("prices"), timeout));
                    assertTrue(c.datasets().jobs().isEmpty());
                    // More than one remote page in at least one of the seven partitions.
                    for (int i = 0; i < 1800; i++) map.put("item-" + i, "4");
                    assertEquals(
                            1801L, sim.result(c.datasets().fromMap("prices").countAsync(), timeout));
                    assertEquals(
                            1801L,
                            sim.result(c.datasets().fromMap("prices").values().countAsync(), timeout));
                    var some = c.datasets().fromMap("prices", List.of("apple", "item-9", "none"));
                    assertEquals(
                            List.of("3", "4"),
                            sim.result(some.values().collectAsync(), timeout).stream()
                                    .sorted()
                                    .toList());
                    c.crash();
                    sim.awaitMembers(3, a, b, d);
                    assertTrue(directory.targets(Datasets.SERVICE).isEmpty());
                    var failure = assertThrows(
                            java.util.concurrent.CompletionException.class,
                            () -> client.count("prices").join());
                    assertTrue(failure.getCause().getMessage().contains("No Dataset executor"));
                    assertEquals("3", b.map("prices").get("apple"));
                });
    }
}
