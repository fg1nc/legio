package io.fginc.legio.cli;

import static io.fginc.legio.cli.TrustFiles.*;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

final class TrustCommands {
    private TrustCommands() {}

    private static final String HELP = """
        Usage: legio cluster <command>
          init --host IP_OR_DNS --out MEMBER_DIR [--port 5743] [--node founder] [--node-host IP_OR_DNS]
          invite ID --host IP_OR_DNS --out FILE
          join --invite-file FILE --out MEMBER_DIR
          nodes
          approve ID CSR_SHA256
          quarantine ID | resume ID | revoke ID
        Set LEGIO_AUTHORITY_DIR for local administration (default ~/.legio-trust).
        """;

    static ExitCode run(List<String> args, Map<String, String> env, PrintStream out, PrintStream err) {
        if (args.isEmpty() || args.equals(List.of("--help"))) {
            out.print(HELP);
            return ExitCode.OK;
        }
        try {
            String command = args.getFirst();
            if (command.equals("join")) {
                var options = options(args, 1, "--invite-file", "--out");
                return join(Path.of(required(options, "--invite-file")), Path.of(required(options, "--out")), out, err);
            }
            Path root = ClusterTrust.directory(env);
            if (command.equals("init")) {
                var options = options(args, 1, "--host", "--port", "--node", "--node-host", "--out");
                ClusterTrust.init(
                        root,
                        required(options, "--host"),
                        Integer.parseInt(options.getOrDefault("--port", "5743")),
                        options.getOrDefault("--node", "founder"),
                        options.getOrDefault("--node-host", options.get("--host")),
                        Path.of(required(options, "--out")));
                out.println("Authority initialized. Start legio-console --trust-admin before starting members.");
                return ExitCode.OK;
            }
            int expected = switch (command) {
                case "invite" -> 6;
                case "nodes" -> 1;
                case "approve" -> 3;
                case "quarantine", "resume", "revoke" -> 2;
                default -> -1;
            };
            if (args.size() != expected) throw new IllegalArgumentException(HELP);
            var authority = new ClusterTrust(root);
            switch (command) {
                case "invite" -> {
                    var options = options(args, 2, "--host", "--out");
                    authority.invite(args.get(1), required(options, "--host"), Path.of(required(options, "--out")));
                    out.println("Private single-use invitation created. Submit and approve within 10 minutes.");
                }
                case "nodes" -> {
                    out.println("ID\tHOST\tSTATE\tEXPIRES\tLAST_CONTACT\tSHA256");
                    out.println(authority.nodes());
                }
                default -> {
                    authority.decide(command, args.get(1), command.equals("approve") ? args.get(2) : "");
                    out.println("Decision recorded.");
                }
            }
            return ExitCode.OK;
        } catch (IllegalArgumentException ex) {
            err.println(ex.getMessage());
            return ExitCode.USAGE;
        } catch (IOException ex) {
            err.println("Trust operation failed: " + ex.getMessage());
            return ExitCode.SERVER;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return ExitCode.SERVER;
        }
    }

    private static Map<String, String> options(List<String> args, int from, String... valid) {
        var result = new HashMap<String, String>();
        for (int i = from; i < args.size(); i += 2) {
            if (i + 1 >= args.size()
                    || !List.of(valid).contains(args.get(i))
                    || result.put(args.get(i), args.get(i + 1)) != null) throw new IllegalArgumentException(HELP);
        }
        return result;
    }

    private static String required(Map<String, String> options, String key) {
        String value = options.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Required: " + key);
        return value;
    }

    private static ExitCode join(Path file, Path folder, PrintStream out, PrintStream err)
            throws IOException, InterruptedException {
        var invite = load(file);
        for (String field : List.of("id", "authority", "pin", "token", "expires"))
            if (invite.getProperty(field, "").isBlank()) throw new IllegalArgumentException("Incomplete invitation");
        String name = id(invite.getProperty("id"));
        URI endpoint = URI.create(invite.getProperty("authority"));
        String pin = invite.getProperty("pin");
        String token = invite.getProperty("token");
        if (!endpoint.toString().equals("https://" + host(endpoint.getHost()) + ":" + endpoint.getPort())
                || endpoint.getPort() < 1
                || endpoint.getPort() > 65535
                || !token.matches("[a-f0-9]{64}")) throw new IllegalArgumentException("Invalid invitation");
        if (Long.parseLong(invite.getProperty("expires")) <= System.currentTimeMillis())
            throw new IllegalArgumentException("Invitation expired");
        try (var client = HttpClient.newBuilder()
                .sslContext(pinned(pin))
                .proxy(HttpClient.Builder.NO_PROXY)
                .connectTimeout(Duration.ofSeconds(5))
                .build()) {
            String password = random();
            byte[] csr = request(folder, password, name);
            String receipt = random();
            var enroll = HttpRequest.newBuilder(endpoint.resolve("/v1/enroll"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Authorization", "Bearer " + token)
                    .header("X-Legio-Receipt", digest(receipt.getBytes(StandardCharsets.US_ASCII)))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(csr))
                    .build();
            if (client.send(enroll, HttpResponse.BodyHandlers.discarding()).statusCode() != 202) {
                err.println("Invitation refused or already used.");
                return ExitCode.AUTH;
            }
            out.println("Pending approval for " + name + ". Compare this CSR SHA-256 with the administrator:");
            out.println(digest(csr));
            out.flush();
            var collect = HttpRequest.newBuilder(endpoint.resolve("/v1/collect"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Authorization", "Bearer " + receipt)
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            long start = System.nanoTime();
            while (System.nanoTime() - start < Duration.ofMinutes(10).toNanos()) {
                Thread.sleep(1000);
                var response = client.send(collect, HttpResponse.BodyHandlers.ofByteArray());
                if (response.statusCode() == 202) continue;
                if (response.statusCode() != 200) {
                    err.println("Request refused or expired.");
                    return ExitCode.AUTH;
                }
                if (response.body().length > 16384) throw new IOException("Oversized grant");
                var issued = new Properties();
                issued.load(new ByteArrayInputStream(response.body()));
                if (!name.equals(issued.getProperty("id"))) throw new IOException("Unexpected node identity");
                install(folder, password, issued, endpoint.toString(), pin);
                out.println("Approved. Start your application with LEGIO_TRUST_DIR=" + folder.toAbsolutePath());
                return ExitCode.OK;
            }
            throw new IOException("Approval timed out");
        }
    }
}
