package io.fginc.legio.nuntius;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.ProtocolException;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/** One Legio SSE request. A partial frame must not advance the resume position. */
final class EventStream {
    interface Receiver {
        void accept(String line) throws InterruptedException;
    }

    /** The request of each connection: the first, then one each time the stream is opened again. */
    interface Requests {
        HttpRequest.Builder next() throws IOException, InterruptedException;
    }

    private final Receiver output;
    private String cursor;
    private volatile long lastLine;
    /** The receiver is at work: no line is read meanwhile, which says nothing of the server. */
    private volatile boolean delivering;

    EventStream(Receiver output) {
        this.output = output;
    }

    void follow(
            ClientTransport client,
            HttpRequest.Builder request,
            java.util.function.BooleanSupplier closed,
            Runnable ready)
            throws IOException, InterruptedException {
        follow(client, () -> request, closed, ready);
    }

    void follow(ClientTransport client, Requests requests, java.util.function.BooleanSupplier closed, Runnable ready)
            throws IOException, InterruptedException {
        boolean connected = false;
        int delay = 250;
        while (!Thread.interrupted()) {
            if (closed.getAsBoolean()) return;
            try {
                var request = requests.next();
                if (cursor != null) request.setHeader("Last-Event-ID", cursor);
                var response = client.send(request.build(), client.stream());
                try (var body = response.body()) {
                    if (response.statusCode() != 200) {
                        throw new HttpStatusException(
                                response.statusCode(), new String(body.readNBytes(4096), StandardCharsets.UTF_8));
                    }
                    String type = response.headers().firstValue("Content-Type").orElse("");
                    if (!type.split(";", 2)[0].strip().equalsIgnoreCase("text/event-stream")) {
                        throw new ProtocolException("Expected text/event-stream");
                    }
                    ready.run();
                    connected = true;
                    delay = 250;
                    lastLine = System.nanoTime();
                    Thread watchdog = ClientTransport.thread(() -> watchSilence(body));
                    watchdog.start();
                    try {
                        read(new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8)));
                    } finally {
                        watchdog.interrupt();
                        watchdog.join();
                    }
                }
            } catch (HttpStatusException status) {
                // 429: the server may not have noticed yet that the previous connection is gone.
                if (!connected || (status.statusCode() / 100 != 5 && status.statusCode() != 429)) throw status;
            } catch (ProtocolException fatal) {
                throw fatal;
            } catch (IOException failure) {
                if (Thread.interrupted()) throw new InterruptedException();
                if (!connected) throw failure;
            }
            if (closed.getAsBoolean()) return;
            Thread.sleep(delay);
            delay = Math.min(5000, delay * 2);
        }
        throw new InterruptedException();
    }

    // A TCP connection can go silent without EOF. The server sends a heartbeat every two seconds.
    private void watchSilence(InputStream body) {
        try {
            long timeout = TimeUnit.SECONDS.toNanos(10);
            long remaining;
            while ((remaining = delivering ? timeout : timeout - (System.nanoTime() - lastLine)) > 0) {
                TimeUnit.NANOSECONDS.sleep(remaining);
            }
            body.close();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } catch (IOException ignored) {
            // The reader is already closing this response.
        }
    }

    private void read(BufferedReader reader) throws IOException, InterruptedException {
        String id = null;
        String data = null;
        for (String line; (line = reader.readLine()) != null; ) {
            if (Thread.interrupted()) throw new InterruptedException();
            lastLine = System.nanoTime();
            if (line.isEmpty()) {
                if (data != null) {
                    delivering = true;
                    try {
                        output.accept(data);
                    } finally {
                        lastLine = System.nanoTime();
                        delivering = false;
                    }
                }
                if (id != null) cursor = id;
                id = null;
                data = null;
            } else if (line.startsWith("id:")) {
                id = line.substring(3).strip();
                if (!id.matches("[0-9]{1,19}")) throw new ProtocolException("Invalid event cursor");
            } else if (line.startsWith("data:")) {
                String value = line.substring(line.startsWith("data: ") ? 6 : 5);
                data = data == null ? value : data + "\n" + value;
            }
        }
    }
}
