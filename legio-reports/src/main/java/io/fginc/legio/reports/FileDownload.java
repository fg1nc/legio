package io.fginc.legio.reports;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.files.api.LegioFiles;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URLEncoder;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;

/** Binary attachment shared by the server and the local web console. */
public final class FileDownload {
    private FileDownload() {}

    /** Sends the length and bytes of the same open version, even if the path is replaced meanwhile. */
    public static void send(HttpExchange ex, LegioFiles files, String path) throws IOException {
        if (path.isEmpty()) throw new IllegalArgumentException("Parameter path is missing");
        if (files.attributes(path).isDirectory()) {
            throw new IllegalArgumentException("A directory cannot be downloaded: " + path);
        }
        String name = path.substring(path.lastIndexOf('/') + 1);
        try (var channel = files.newReadChannel(path)) {
            long length = channel.size();
            ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
            ex.getResponseHeaders()
                    .set(
                            "Content-Disposition",
                            "attachment; filename*=UTF-8''"
                                    + URLEncoder.encode(name, StandardCharsets.UTF_8)
                                            .replace("+", "%20"));
            // Close the exchange itself on a failed read, so the JDK closes the connection
            // when the fixed-length response is incomplete.
            try (ex) {
                if (ex.getRequestMethod().equals("HEAD") || length == 0) {
                    ex.getResponseHeaders().set("Content-Length", Long.toString(length));
                    ex.sendResponseHeaders(200, -1); // zero would enable chunked encoding
                    return;
                }
                ex.sendResponseHeaders(200, length);
                copy(Channels.newInputStream(channel), ex.getResponseBody());
            }
        }
    }

    /** Copies {@code in} to the client; a failed write or flush means the client is gone. */
    private static void copy(InputStream in, OutputStream out) throws IOException {
        byte[] buffer = new byte[64 * 1024];
        for (int n; (n = in.read(buffer)) >= 0; ) {
            try {
                out.write(buffer, 0, n);
            } catch (IOException e) {
                throw new ClientDisconnectedException(e);
            }
        }
        try {
            out.flush();
        } catch (IOException e) {
            throw new ClientDisconnectedException(e);
        }
    }

    /**
     * The client went away before the end of the file, by cancelling the download or losing its
     * connection: not a failure of the node, which reads its blocks normally.
     */
    public static final class ClientDisconnectedException extends IOException {
        private ClientDisconnectedException(IOException cause) {
            super("Client closed the connection: " + cause.getMessage(), cause);
        }
    }
}
