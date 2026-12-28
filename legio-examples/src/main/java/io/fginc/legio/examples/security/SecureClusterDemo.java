package io.fginc.legio.examples.security;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * Securing the links between nodes: mutual TLS 1.3 (both nodes present a certificate signed by the
 * cluster's authority) and a cluster secret (each node proves it holds it, without sending it). A
 * node that lacks either one cannot join.
 *
 * <p>In production the PKCS12 stores come from your PKI (cert-manager, Vault...) and the settings
 * from {@code LEGIO_TLS_KEYSTORE}, {@code LEGIO_TLS_TRUSTSTORE} (and their passwords) and
 * {@code LEGIO_CLUSTER_SECRET}. Here the JDK's {@code keytool} makes a certificate authority for
 * this cluster only and one node certificate it signs, in a temporary directory. With the default
 * peer verification (the authority, not the names), the same key store serves every node.
 *
 * <p>What you should see: two nodes forming a cluster over mTLS and reading each other's writes;
 * a third node with a valid certificate but another secret starting alone, the cluster keeping
 * its two members. The nodes' logs ({@code -Plogs=info}) show the refusal once on each side:
 * "Connection refused: ... does not hold this cluster's secret".
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=secure-cluster}.
 */
public final class SecureClusterDemo {

    private static final char[] PASSWORD = "demo-only".toCharArray();

    private SecureClusterDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("secure-cluster");
    }

    public static void run(DemoOutput out) throws Exception {
        Path dir = Files.createTempDirectory("legio-demo-tls");
        try {
            out.step("a certificate authority for this cluster, and a node certificate it signs (keytool)");
            Path keyStore = dir.resolve("node.p12");
            Path trustStore = dir.resolve("truststore.p12");
            makeStores(dir, keyStore, trustStore);
            TlsConfig tls = TlsConfig.builder()
                    .keyStore(keyStore, PASSWORD) // this node's key and certificate
                    .trustStore(trustStore, PASSWORD) // the authority: whom to accept
                    .build();
            // Every node holds the secret. Without TLS it would authenticate the nodes but encrypt
            // nothing; with TLS it is a second lock: a stolen certificate alone is not enough.
            String secret = "demo secret: in production, openssl rand -base64 32";

            try (DemoCluster cluster = DemoCluster.withSlots(3)) {
                LegioNode a = cluster.start(0, secured(tls, secret));
                LegioNode b = cluster.start(1, secured(tls, secret));
                cluster.awaitMembers(2, a, b);
                out.step("two nodes over mutual TLS with the cluster secret: " + a.members());

                // Maps work as without TLS: the transport encrypts below them.
                Map<String, String> accounts = a.memberMap("accounts");
                accounts.put("alice", "1200 EUR");
                String read = b.<String, String>memberMap("accounts").get("alice");
                out.println("written on one node, read on the other: alice = " + read);
                Expect.that("1200 EUR".equals(read), "the other node reads the value");

                out.step("a third node: valid certificate, wrong secret");
                LegioNode intruder = cluster.start(2, secured(tls, "not the secret of this cluster"));
                out.println("the intruder sees " + intruder.members().size() + " member: itself");
                out.println("the cluster still has " + a.members().size() + " members");
                Expect.that(intruder.members().size() == 1, "the intruder starts alone");
                Expect.that(a.members().size() == 2 && b.members().size() == 2, "the cluster keeps its members");
            }
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                for (Path f : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(f);
                }
            }
        }
    }

    private static UnaryOperator<LegioConfig.Builder> secured(TlsConfig tls, String secret) {
        return config -> config.tls(tls).clusterSecret(secret);
    }

    /** keytool: an authority, a node key it signs, and a trust store holding the authority's certificate. */
    private static void makeStores(Path dir, Path keyStore, Path trustStore) throws IOException, InterruptedException {
        String ca = dir.resolve("ca.p12").toString();
        String caPem = dir.resolve("ca.pem").toString();
        String csr = dir.resolve("node.csr").toString();
        String pem = dir.resolve("node.pem").toString();
        String ks = keyStore.toString();
        keytool(
                "-genkeypair",
                "-alias",
                "ca",
                "-keyalg",
                "EC",
                "-groupname",
                "secp256r1",
                "-dname",
                "CN=Demo cluster CA",
                "-ext",
                "bc:c",
                "-validity",
                "1",
                "-keystore",
                ca);
        keytool("-exportcert", "-alias", "ca", "-rfc", "-file", caPem, "-keystore", ca);
        keytool("-importcert", "-noprompt", "-alias", "ca", "-file", caPem, "-keystore", trustStore.toString());
        keytool(
                "-genkeypair",
                "-alias",
                "node",
                "-keyalg",
                "EC",
                "-groupname",
                "secp256r1",
                "-dname",
                "CN=legio-node",
                "-validity",
                "1",
                "-keystore",
                ks);
        keytool("-certreq", "-alias", "node", "-file", csr, "-keystore", ks);
        keytool("-gencert", "-alias", "ca", "-infile", csr, "-outfile", pem, "-rfc", "-validity", "1", "-keystore", ca);
        keytool("-importcert", "-noprompt", "-alias", "ca", "-file", caPem, "-keystore", ks);
        keytool("-importcert", "-alias", "node", "-file", pem, "-keystore", ks);
    }

    private static void keytool(String... args) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.addAll(List.of(args));
        command.addAll(List.of("-storetype", "PKCS12", "-storepass", new String(PASSWORD)));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (process.waitFor() != 0) {
            throw new IOException("keytool " + args[0] + " failed: " + output);
        }
    }
}
