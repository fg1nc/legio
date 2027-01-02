package io.fginc.legio.nuntius.quarkus;

import io.fginc.legio.api.Legio;
import io.fginc.legio.test.ClientTlsServer;
import io.quarkus.test.component.QuarkusComponentTestExtension;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import javax.net.ssl.SSLContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class NuntiusTlsTest {
    private static final ClientTlsServer SERVER;

    static {
        try {
            SERVER = new ClientTlsServer();
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Singleton
    static class Certificates {
        @Produces
        @Named("legioClientSslContext")
        SSLContext client() {
            return SERVER.context();
        }
    }

    @RegisterExtension
    static final QuarkusComponentTestExtension arc = QuarkusComponentTestExtension.builder()
            .addComponentClasses(NuntiusProducer.class, Certificates.class)
            .configProperty("legio.client.servers", SERVER.origin().toString())
            .configProperty("legio.client.request-timeout", "PT2S")
            .configProperty("legio.client.connect-timeout", "PT3S")
            .build();

    @Inject
    Legio client;

    @Test
    void usesTheNamedTlsContextAndTimeoutForTheInjectedClient() throws Exception {
        SERVER.verify(client);
    }

    @AfterAll
    static void stop() {
        SERVER.close();
    }
}
