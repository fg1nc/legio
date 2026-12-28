package io.fginc.legio.spring.boot;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

class LegioAutoConfigurationTest {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class Application {}

    record Client(LegioNode node) {}

    private static AnnotationConfigApplicationContext context(Map<String, Object> properties) {
        var context = new AnnotationConfigApplicationContext();
        var sources = context.getEnvironment().getPropertySources();
        sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        sources.addFirst(new MapPropertySource("test", properties));
        // Boot must discover the starter via AutoConfiguration.imports.
        context.register(Application.class);
        return context;
    }

    @Test
    void injectsOneUsableNodeByDefaultAndClosesIt() {
        LegioNode node;
        try (var context = context(Map.of())) {
            context.register(Client.class);
            context.refresh();
            node = context.getBean(Client.class).node();
            assertSame(context.getBean(LegioNode.class), node);
            assertTrue(node.isReady());
            assertEquals("legio", node.info().clusterName());
            assertEquals("127.0.0.1", node.localMember().host());
            var defaults = context.getBean(LegioProperties.class);
            assertEquals(LegioConfig.DEFAULT_PORT, defaults.port());
            assertFalse(defaults.multicast());
            var orders = node.<String, String>memberMap("orders");
            orders.put("A", "ready");
            assertEquals("ready", orders.get("A"));
        }
        assertFalse(node.isReady());
        assertThrows(io.fginc.legio.api.LegioException.class, () -> io.fginc.legio.operations.FileAccess.on(node));
    }

    @Test
    void leavesAnApplicationOwnedNodeAlone() {
        try (var supplied = LegioNode.start(LegioConfig.builder()
                .clusterName("application")
                .persistIdentity(false)
                .port(TestPorts.one())
                .multicast(false)
                .build())) {
            // Invalid starter settings must not even be bound if a node is supplied.
            try (var context = context(Map.of("legio.port", "invalid"))) {
                context.registerBean(
                        "supplied", LegioNode.class, () -> supplied, bean -> bean.setDestroyMethodName(""));
                context.register(Client.class);
                context.refresh();
                assertSame(supplied, context.getBean(LegioNode.class));
                assertSame(supplied, context.getBean(Client.class).node());
            }
            assertTrue(supplied.isReady());
        }
    }

    @Test
    void reusesTheSamePortAndIdentityAfterClosingTheFirstContext(@TempDir Path directory) {
        int port = TestPorts.one();
        var properties = Map.<String, Object>of(
                "legio.cluster-name", "orders",
                "legio.port", Integer.toString(port),
                "legio.port-auto-increment", "false",
                "legio.backup-count", "2",
                "legio.data-dir", directory.toString());
        LegioNode first;
        try (var context = context(properties)) {
            context.refresh();
            first = context.getBean(LegioNode.class);
            assertTrue(first.isReady());
            assertEquals("orders", first.info().clusterName());
            assertEquals(2, first.info().backupCount());
            assertEquals(port, first.localMember().port());
            assertEquals(directory, context.getBean(LegioProperties.class).dataDir());
        }
        assertFalse(first.isReady());
        LegioNode second;
        try (var context = context(properties)) {
            context.refresh();
            second = context.getBean(LegioNode.class);
            assertNotSame(first, second);
            assertTrue(second.isReady());
            assertEquals(first.localMember(), second.localMember());
        }
        assertFalse(second.isReady());
    }

    @Test
    void joinsASeedUsingTheConfiguredSecret() {
        int[] ports = TestPorts.free(2);
        String secret = "local-test-cluster-secret";
        try (var seed = LegioNode.start(LegioConfig.builder()
                        .clusterName("peers")
                        .clusterSecret(secret)
                        .bindAddress("127.0.0.1")
                        .multicast(false)
                        .port(ports[0])
                        .portAutoIncrement(false)
                        .persistIdentity(false)
                        .build());
                var context = context(Map.of(
                        "legio.cluster-name",
                        "peers",
                        "legio.cluster-secret",
                        secret,
                        "legio.port",
                        ports[1],
                        "legio.seeds",
                        "127.0.0.1:" + ports[0]))) {
            context.refresh();
            var node = context.getBean(LegioNode.class);
            assertTrue(node.members().contains(seed.localMember()));
            assertFalse(context.getBean(LegioProperties.class).toString().contains(secret));
        }
    }

    @Test
    void disabledStarterDoesNotStartANode() {
        try (var context = context(Map.of("legio.enabled", "false"))) {
            context.refresh();
            assertTrue(context.getBeansOfType(LegioNode.class).isEmpty());
        }
    }

    @Test
    void rejectsAnInvalidPortAtStartup() {
        try (var context = context(Map.of("legio.port", "0"))) {
            var failure = assertThrows(BeanCreationException.class, context::refresh);
            assertTrue(failure.getMostSpecificCause().getMessage().contains("port out of range"));
        }
    }
}
