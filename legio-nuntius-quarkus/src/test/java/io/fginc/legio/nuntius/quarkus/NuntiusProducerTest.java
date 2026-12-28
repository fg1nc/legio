package io.fginc.legio.nuntius.quarkus;

import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import io.fginc.legio.test.ClientServer;
import io.quarkus.test.component.QuarkusComponentTestExtension;
import jakarta.inject.Inject;
import java.io.IOException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class NuntiusProducerTest {
    private static final ClientServer server;

    static {
        try {
            server = new ClientServer();
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @RegisterExtension
    static final QuarkusComponentTestExtension arc = QuarkusComponentTestExtension.builder()
            .addComponentClasses(NuntiusProducer.class)
            .configProperty("legio.client.servers", server.origins())
            .configProperty("legio.client.token", "example")
            .build();

    @Inject
    Legio client;

    @Inject
    Nuntius concrete;

    static Legio managed;

    @Test
    void injectsOneThinClient() {
        managed = client;
        server.verify(client, concrete);
    }

    @AfterAll
    static void disposed() {
        try (server) {
            if (managed != null) ClientServer.verifyClosed(managed);
        }
    }
}
