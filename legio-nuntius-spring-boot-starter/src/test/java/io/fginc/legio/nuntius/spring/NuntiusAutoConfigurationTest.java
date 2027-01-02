package io.fginc.legio.nuntius.spring;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.test.ClientServer;
import io.fginc.legio.test.ClientTlsServer;
import java.util.Map;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;

class NuntiusAutoConfigurationTest {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class Application {}

    private static AnnotationConfigApplicationContext application(Map<String, Object> properties) {
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", properties));
        context.register(Application.class);
        return context;
    }

    @Test
    void injectsAndClosesOneThinClient() throws Exception {
        try (var server = new ClientServer()) {
            Legio client;
            try (var context = application(server.properties())) {
                context.refresh();
                client = context.getBean(Legio.class);
                server.verify(client, context.getBean(Nuntius.class));
            }
            ClientServer.verifyClosed(client);
        }
    }

    @Test
    void doesNotStartWithoutServersOrReplaceAnApplicationBean() {
        try (var context = application(Map.of())) {
            context.refresh();
            assertTrue(context.getBeansOfType(Legio.class).isEmpty());
        }
        try (var context = application(Map.of("legio.client.servers", "broken"));
                var custom = Nuntius.connect(java.net.URI.create("http://localhost"))) {
            context.registerBean(Legio.class, () -> custom);
            context.refresh();
            assertSame(custom, context.getBean(Legio.class));
        }
    }

    @Test
    void usesTheNamedTlsContextAndTimeoutForTheInjectedClient() throws Exception {
        try (var server = new ClientTlsServer();
                var context = application(Map.of(
                        "legio.client.servers",
                        server.origin().toString(),
                        "legio.client.request-timeout",
                        "PT2S",
                        "legio.client.connect-timeout",
                        "PT3S"))) {
            var other = SSLContext.getDefault();
            context.registerBean("other", SSLContext.class, () -> other);
            context.registerBean("legioClientSslContext", SSLContext.class, server::context);
            context.refresh();
            server.verify(context.getBean(Legio.class));
        }
    }
}
