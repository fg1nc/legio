package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;
import io.fginc.legio.cli.LegioClient;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** A page that stops reading holds back no other page of the live view. */
class LiveEventsTest {

    @Test
    @SuppressWarnings("try")
    void aSlowPageDoesNotFreezeTheOthers() throws Exception {
        AtomicInteger reads = new AtomicInteger();
        class Fake implements java.lang.reflect.InvocationHandler {
            @Override
            public Object invoke(Object proxy, java.lang.reflect.Method method, Object[] args) {
                return switch (method.getName()) {
                    case "reports", "services", "compute" ->
                        Proxy.newProxyInstance(
                                method.getReturnType().getClassLoader(), new Class<?>[] {method.getReturnType()}, this);
                    case "info" -> "{\"read\":" + reads.incrementAndGet() + "}";
                    case "applications" -> java.util.List.of();
                    default -> throw new UnsupportedOperationException(method.getName());
                };
            }
        }
        LegioClient client = (LegioClient) Proxy.newProxyInstance(
                LegioClient.class.getClassLoader(), new Class<?>[] {LegioClient.class}, new Fake());
        CountDownLatch stuck = new CountDownLatch(1);
        // Takes the first state, then blocks as a page whose connection is full.
        OutputStream full = new OutputStream() {
            private int writes;

            @Override
            public void write(int b) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void write(byte[] b, int off, int len) throws java.io.InterruptedIOException {
                if (writes++ == 0) return;
                stuck.countDown();
                try {
                    Thread.sleep(Long.MAX_VALUE);
                } catch (InterruptedException e) {
                    throw new java.io.InterruptedIOException();
                }
            }
        };
        ByteArrayOutputStream received = new ByteArrayOutputStream();
        OutputStream reading = new OutputStream() {
            @Override
            public void write(int b) {
                synchronized (received) {
                    received.write(b);
                }
            }

            @Override
            public void write(byte[] b, int off, int len) {
                synchronized (received) {
                    received.write(b, off, len);
                }
            }
        };
        try (LiveEvents events = new LiveEvents(client)) {
            Thread slow = Thread.ofVirtual().start(() -> stream(events, new Exchange(full)));
            assertTrue(stuck.await(10, TimeUnit.SECONDS), "the slow page took a change");
            Thread fast = Thread.ofVirtual().start(() -> stream(events, new Exchange(reading)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (infoEvents(received) < 4 && System.nanoTime() < deadline) Thread.sleep(50);
            assertTrue(infoEvents(received) >= 4, "the other page kept following: " + text(received));
            assertEquals(2, events.pages());
            events.close(); // ends the streams; closing twice is harmless
            fast.join(5_000);
            slow.interrupt();
            slow.join(5_000);
        }
    }

    private static void stream(LiveEvents events, HttpExchange exchange) {
        try {
            events.stream(exchange);
        } catch (java.io.IOException ignored) {
            // the page is gone
        }
    }

    private static String text(ByteArrayOutputStream received) {
        synchronized (received) {
            return received.toString(StandardCharsets.UTF_8);
        }
    }

    private static int infoEvents(ByteArrayOutputStream received) {
        return text(received).split("event: info", -1).length - 1;
    }

    /** Just enough of an exchange for a stream. */
    private static final class Exchange extends HttpExchange {
        private final Headers request = new Headers();
        private final Headers response = new Headers();
        private final OutputStream body;
        private int code = -1;

        Exchange(OutputStream body) {
            this.body = body;
        }

        @Override
        public Headers getRequestHeaders() {
            return request;
        }

        @Override
        public Headers getResponseHeaders() {
            return response;
        }

        @Override
        public URI getRequestURI() {
            return URI.create("/api/events");
        }

        @Override
        public String getRequestMethod() {
            return "GET";
        }

        @Override
        public HttpContext getHttpContext() {
            return null;
        }

        @Override
        public void close() {}

        @Override
        public InputStream getRequestBody() {
            return InputStream.nullInputStream();
        }

        @Override
        public OutputStream getResponseBody() {
            return body;
        }

        @Override
        public void sendResponseHeaders(int rCode, long responseLength) {
            code = rCode;
        }

        @Override
        public InetSocketAddress getRemoteAddress() {
            return new InetSocketAddress("127.0.0.1", 1);
        }

        @Override
        public int getResponseCode() {
            return code;
        }

        @Override
        public InetSocketAddress getLocalAddress() {
            return new InetSocketAddress("127.0.0.1", 2);
        }

        @Override
        public String getProtocol() {
            return "HTTP/1.1";
        }

        @Override
        public Object getAttribute(String name) {
            return null;
        }

        @Override
        public void setAttribute(String name, Object value) {}

        @Override
        public void setStreams(InputStream i, OutputStream o) {}

        @Override
        public HttpPrincipal getPrincipal() {
            return null;
        }
    }
}
