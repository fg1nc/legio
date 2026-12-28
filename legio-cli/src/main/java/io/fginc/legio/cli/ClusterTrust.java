package io.fginc.legio.cli;

import static io.fginc.legio.cli.TrustFiles.*;

import java.io.IOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Properties;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

/// Local issuer and admission registry shared by the administrative CLI and the dedicated console.
/// The authority directory must be inaccessible to ordinary members and their workloads.
public final class ClusterTrust {
    /// @param env local environment
    /// @return the private authority directory used by administrative commands
    public static Path directory(java.util.Map<String, String> env) {
        String path = env.getOrDefault("LEGIO_AUTHORITY_DIR", System.getProperty("user.home") + "/.legio-trust");
        if (path.isBlank()) throw new IllegalArgumentException("Empty LEGIO_AUTHORITY_DIR");
        return Path.of(path);
    }

    static final long TTL = Duration.ofMinutes(10).toMillis();
    private final Path root;
    private final Properties config;
    private final String password;

    /// Opens an initialized authority without starting a member.
    /// @param root private directory created by legio cluster init
    /// @throws IOException if the authority is unavailable
    public ClusterTrust(Path root) throws IOException {
        this.root = root;
        config = load(root.resolve("authority.properties"));
        password = config.getProperty("password");
    }

    /// @return the listener authorized to accept certificate requests
    public URI endpoint() {
        return URI.create(config.getProperty("endpoint"));
    }

    /// @return a TLS server context for the issuer, with a separate HTTPS identity
    /// @throws IOException if the issuer's key cannot be loaded
    public SSLContext context() throws IOException {
        try (var input = Files.newInputStream(root.resolve("https.p12"))) {
            var ks = KeyStore.getInstance("PKCS12");
            ks.load(input, password.toCharArray());
            var km = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            km.init(ks, password.toCharArray());
            var ctx = SSLContext.getInstance("TLSv1.3");
            ctx.init(km.getKeyManagers(), null, null);
            return ctx;
        } catch (GeneralSecurityException error) {
            throw new IOException("Cannot load enrollment keys", error);
        }
    }

    static void init(Path root, String host, int port, String founder, String founderHost, Path out)
            throws IOException {
        host(founderHost);
        host(host);
        id(founder);
        if (port < 1 || port > 65535) throw new IllegalArgumentException("Invalid issuer port");
        if (Files.exists(out)
                || out.toAbsolutePath()
                        .normalize()
                        .startsWith(root.toAbsolutePath().normalize()))
            throw new IllegalArgumentException("Choose a new member directory outside the authority");
        mkdir(root);
        String password = random();
        var ca = root.resolve("ca.p12");
        key(
                ca,
                password,
                "-genkeypair",
                "-alias",
                "ca",
                "-keyalg",
                "EC",
                "-groupname",
                "secp256r1",
                "-dname",
                "CN=Legio issuer",
                "-ext",
                "BC:c=ca:true,pathlen:0",
                "-ext",
                "KU:c=keyCertSign,cRLSign",
                "-validity",
                "3650");
        key(
                ca,
                password,
                "-exportcert",
                "-alias",
                "ca",
                "-file",
                root.resolve("ca.der").toString());
        var https = root.resolve("https.p12");
        key(
                https,
                password,
                "-genkeypair",
                "-alias",
                "https",
                "-keyalg",
                "EC",
                "-groupname",
                "secp256r1",
                "-dname",
                "CN=" + host,
                "-ext",
                san(host),
                "-ext",
                "EKU=serverAuth",
                "-validity",
                "3650");
        key(
                https,
                password,
                "-exportcert",
                "-alias",
                "https",
                "-file",
                root.resolve("https.der").toString());
        var props = new Properties();
        props.setProperty("password", password);
        props.setProperty("secret", random());
        props.setProperty("endpoint", "https://" + host + ":" + port);
        save(root.resolve("authority.properties"), props, false);
        var registry = new ClusterTrust(root);
        var state = new Properties();
        String localPassword = random();
        byte[] csr = request(out, localPassword, founder);
        state.setProperty(founder + ".host", founderHost);
        registry.sign(state, founder, csr);
        install(
                out,
                localPassword,
                registry.issued(state, founder),
                registry.endpoint().toString(),
                blob(root.resolve("https.der")));
        save(root.resolve("registry.properties"), state, false);
    }

    private interface Operation<T> {
        T apply(Properties state) throws IOException;
    }

    // Serialize the short read/modify/atomic-rename operation across both CLI and console processes.
    private <T> T locked(Operation<T> operation) throws IOException {
        synchronized (ClusterTrust.class) {
            try (var file = FileChannel.open(
                            root.resolve("registry.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                    var _ = file.lock()) {
                Path ledger = root.resolve("registry.properties");
                var state = load(ledger);
                var before = (Properties) state.clone();
                T value = operation.apply(state);
                if (!state.equals(before)) save(ledger, state, true);
                return value;
            }
        }
    }

    private static List<String> names(Properties state) {
        return state.stringPropertyNames().stream()
                .filter(k -> k.endsWith(".state"))
                .map(k -> k.substring(0, k.indexOf('.')))
                .sorted()
                .toList();
    }

    private static long time(Properties state, String key) {
        return Long.parseLong(state.getProperty(key, "0"));
    }

    private static String status(Properties state, String name) {
        String value = state.getProperty(name + ".state", "UNKNOWN");
        if (List.of("INVITED", "PENDING", "APPROVED", "QUARANTINED").contains(value)
                && time(state, name + ".expires") <= System.currentTimeMillis()) return "EXPIRED";
        return value;
    }

    private static String hash(String secret) {
        return digest(secret.getBytes(StandardCharsets.US_ASCII));
    }

    private static String find(Properties state, String field, String token) {
        if (token == null || !token.matches("[a-f0-9]{64}")) return null;
        String hash = hash(token);
        for (String name : names(state)) if (hash.equals(state.getProperty(name + "." + field))) return name;
        return null;
    }

    void invite(String name, String address, Path output) throws IOException {
        id(name);
        host(address);
        locked(state -> {
            if (names(state).size() >= 1024) throw new IllegalArgumentException("Registry full");
            if (!status(state, name).equals("UNKNOWN")) throw new IllegalArgumentException("Use a new member ID");
            var invitation = new Properties();
            String token = random();
            String expires = Long.toString(System.currentTimeMillis() + TTL);
            invitation.setProperty("authority", endpoint().toString());
            invitation.setProperty("pin", blob(root.resolve("https.der")));
            invitation.setProperty("id", name);
            invitation.setProperty("token", token);
            invitation.setProperty("expires", expires);
            state.setProperty(name + ".state", "INVITED");
            state.setProperty(name + ".host", address);
            state.setProperty(name + ".invite", hash(token));
            state.setProperty(name + ".expires", expires);
            save(output, invitation, false);
            return null;
        });
    }

    /// Atomically exchanges a single-use invitation for one pending, locally generated CSR.
    /// @param token invitation capability
    /// @param receiptHash SHA-256 of a separate client-generated pickup capability
    /// @param csr PKCS10 request, verified by keytool when approved
    /// @return whether the request was accepted
    /// @throws IOException if the registry could not be updated
    public boolean submit(String token, String receiptHash, byte[] csr) throws IOException {
        if (receiptHash == null || !receiptHash.matches("[0-9a-f]{64}") || csr.length < 1 || csr.length > 8192)
            return false;
        return locked(state -> {
            String name = find(state, "invite", token);
            if (name == null || !status(state, name).equals("INVITED")) return false;
            state.remove(name + ".invite");
            state.setProperty(name + ".state", "PENDING");
            state.setProperty(name + ".receipt", receiptHash);
            state.setProperty(name + ".csr", Base64.getEncoder().encodeToString(csr));
            state.setProperty(name + ".request", digest(csr));
            return true;
        });
    }

    private void sign(Properties state, String name, byte[] csr) throws IOException {
        Path input = Files.createTempFile(root, "request-", ".csr");
        Path result = Files.createTempFile(root, "member-", ".der");
        try {
            Files.write(input, csr);
            // Do not honor extensions requested by the client. The administrator owns name and SAN.
            key(
                    root.resolve("ca.p12"),
                    password,
                    "-gencert",
                    "-alias",
                    "ca",
                    "-infile",
                    input.toString(),
                    "-outfile",
                    result.toString(),
                    "-dname",
                    "CN=" + name,
                    "-validity",
                    "90",
                    "-ext",
                    "BC:c=ca:false",
                    "-ext",
                    "KU:c=digitalSignature",
                    "-ext",
                    "EKU=clientAuth,serverAuth",
                    "-ext",
                    san(state.getProperty(name + ".host")));
            String encoded = blob(result);
            var cert = certificate(encoded);
            if (cert.getBasicConstraints() >= 0) throw new IOException("Unexpected CA certificate");
            state.setProperty(name + ".certificate", encoded);
            state.setProperty(name + ".fingerprint", digest(Files.readAllBytes(result)));
            state.setProperty(
                    name + ".expires", Long.toString(cert.getNotAfter().getTime()));
            String lease = random();
            state.setProperty(name + ".lease", hash(lease));
            state.setProperty(name + ".grant", lease);
            state.setProperty(name + ".pickupUntil", Long.toString(System.currentTimeMillis() + TTL));
            state.setProperty(name + ".state", "APPROVED");
            state.remove(name + ".csr");
        } finally {
            Files.deleteIfExists(input);
            Files.deleteIfExists(result);
        }
    }

    private Properties issued(Properties state, String name) throws IOException {
        Properties p = new Properties();
        p.setProperty("id", name);
        p.setProperty("host", state.getProperty(name + ".host"));
        p.setProperty("lease", (String) state.remove(name + ".grant"));
        p.setProperty("secret", config.getProperty("secret"));
        p.setProperty("ca", blob(root.resolve("ca.der")));
        p.setProperty("certificate", state.getProperty(name + ".certificate"));
        state.remove(name + ".receipt");
        state.remove(name + ".pickupUntil");
        return p;
    }

    /// @param receipt single-use pickup capability
    /// @return null if refused, empty if still pending, otherwise the approved credentials
    /// @throws IOException if the registry is unavailable
    public byte[] collect(String receipt) throws IOException {
        return locked(state -> {
            String name = find(state, "receipt", receipt);
            if (name == null) return null;
            String value = status(state, name);
            if (value.equals("PENDING")) return new byte[0];
            if (!value.equals("APPROVED") || time(state, name + ".pickupUntil") <= System.currentTimeMillis())
                return null;
            return encode(issued(state, name));
        });
    }

    /// @param token credential issued to one member
    /// @return approved certificate fingerprints or null when the caller must disconnect
    /// @throws IOException if the registry is unavailable
    public String lease(String token) throws IOException {
        return locked(state -> {
            String name = find(state, "lease", token);
            if (name == null || !"APPROVED".equals(status(state, name))) return null;
            long now = System.currentTimeMillis();
            if (now - time(state, name + ".seen") >= 5000) state.setProperty(name + ".seen", Long.toString(now));
            StringBuilder list = new StringBuilder();
            for (String peer : names(state)) {
                if (status(state, peer).equals("APPROVED"))
                    list.append(state.getProperty(peer + ".fingerprint")).append('\n');
            }
            return list.toString();
        });
    }

    /// Applies a local administrator decision. A revocation is terminal.
    /// @param action approve, quarantine, resume or revoke
    /// @param name member ID
    /// @param request expected CSR fingerprint for approval
    /// @throws IOException if issuing the certificate or saving the decision fails
    public void decide(String action, String name, String request) throws IOException {
        id(name);
        locked(state -> {
            String value = status(state, name);
            if (action.equals("approve")
                    && value.equals("PENDING")
                    && state.getProperty(name + ".request").equals(request)) {
                sign(state, name, Base64.getDecoder().decode(state.getProperty(name + ".csr")));
            } else if (action.equals("quarantine") && value.equals("APPROVED")) {
                state.setProperty(name + ".state", "QUARANTINED");
            } else if (action.equals("resume") && value.equals("QUARANTINED")) {
                state.setProperty(name + ".state", "APPROVED");
            } else if (action.equals("revoke") && !value.equals("UNKNOWN") && !value.equals("REVOKED")) {
                state.setProperty(name + ".state", "REVOKED");
                for (String field : List.of("invite", "receipt", "csr", "grant", "lease", "pickupUntil"))
                    state.remove(name + "." + field);
            } else
                throw new IllegalArgumentException("Invalid decision, stale request fingerprint or expired membership");
            return null;
        });
    }

    /// Returns a public certificate for one side of a maintenance request.
    /// @param token lease of the caller
    /// @param administrator explicitly designated operator profile, null disables the role
    /// @param target requested member ID, or null when a server verifies the operator
    /// @return approved ID, host and certificate, or null for a denied request
    /// @throws IOException if the registry is unavailable
    public String maintenancePeer(String token, String administrator, String target) throws IOException {
        if (administrator == null || !administrator.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,62}")) return null;
        return locked(state -> {
            String caller = find(state, "lease", token);
            if (caller == null || !"APPROVED".equals(status(state, caller))) return null;
            if (target != null && !caller.equals(administrator)) return null;
            String name = target == null ? administrator : target;
            if (!name.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,62}") || !"APPROVED".equals(status(state, name))) return null;
            return name + "\t" + state.getProperty(name + ".host") + "\t" + state.getProperty(name + ".certificate");
        });
    }

    /// Limited registry projection for the reader explicitly named by the authority.
    /// The decision and certificate lifetime are independent. In particular, an invitation
    /// deadline must never be reported as a certificate expiry.
    ///
    /// @param token member lease credential
    /// @param observer member ID configured by the administrator, or null to disable access
    /// @return tab-separated IDs, decisions and certificate expiry times in epoch milliseconds
    ///         (zero for unissued certificates), or null when access is denied
    /// @throws IOException if the registry is unavailable
    public String observations(String token, String observer) throws IOException {
        if (observer == null) return null;
        return locked(state -> {
            String caller = find(state, "lease", token);
            if (!observer.equals(caller) || !status(state, caller).equals("APPROVED")) return null;
            var rows = new ArrayList<String>();
            for (String name : names(state)) {
                boolean issued = state.containsKey(name + ".certificate");
                rows.add(id(name) + "\t" + (issued ? state.getProperty(name + ".state") : status(state, name)) + "\t"
                        + (issued ? time(state, name + ".expires") : 0));
            }
            return String.join("\n", rows);
        });
    }

    /// @return tab-separated public details only, one row per member
    /// @throws IOException if the registry cannot be read
    public String nodes() throws IOException {
        return locked(state -> {
            var rows = new ArrayList<String>();
            for (String name : names(state)) {
                String value = status(state, name);
                long seen = time(state, name + ".seen");
                rows.add(String.join(
                        "\t",
                        name,
                        state.getProperty(name + ".host"),
                        value,
                        Instant.ofEpochMilli(time(state, name + ".expires")).toString(),
                        seen == 0 ? "-" : Instant.ofEpochMilli(seen).toString(),
                        state.getProperty(name + ".fingerprint", state.getProperty(name + ".request", "-"))));
            }
            return String.join("\n", rows);
        });
    }
}
