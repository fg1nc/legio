package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(15)
class ClientTransportTest {
    @Test
    void theJarSelectsVirtualThreadsFromJava21() throws Exception {
        var reader = ClientTransport.thread(() -> {});
        assertTrue(reader.isDaemon());
        assertEquals(Thread.State.NEW, reader.getState());
        if (Runtime.version().feature() >= 21) {
            assertEquals(true, Thread.class.getMethod("isVirtual").invoke(reader));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeCancelsPendingRequestsAndOpenBodies(boolean streaming) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var received = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        server.createContext("/", exchange -> {
            try (exchange) {
                if (streaming) {
                    exchange.sendResponseHeaders(200, 2);
                    exchange.getResponseBody().write(1);
                    exchange.getResponseBody().flush();
                } else received.countDown();
                release.await();
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        var transport = new ClientTransport(new NuntiusConfig().httpClient());
        try {
            var uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            var request = HttpRequest.newBuilder(uri).build();
            var response = new FutureTask<>(() -> {
                if (!streaming)
                    return transport
                            .send(request, HttpResponse.BodyHandlers.discarding())
                            .statusCode();
                try (var body = transport.send(request, transport.stream()).body()) {
                    assertEquals(1, body.read());
                    received.countDown();
                    return body.read();
                }
            });
            ClientTransport.thread(response).start();
            assertTrue(received.await(5, TimeUnit.SECONDS));
            transport.close();
            var failure = assertThrows(ExecutionException.class, () -> response.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IOException.class, failure.getCause());
        } finally {
            release.countDown();
            transport.close();
            server.stop(0);
        }
    }
}
