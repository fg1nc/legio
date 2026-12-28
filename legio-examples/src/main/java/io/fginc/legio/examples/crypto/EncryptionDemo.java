package io.fginc.legio.examples.crypto;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.FileTreeConfig;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.KeyProvider;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.LocalDate;
import java.util.Map;
import java.util.function.UnaryOperator;

/**
 * Client-side encryption: the values of an encrypted map or file tree are sealed (AES-256-GCM) in the
 * JVM that writes them and opened in the JVM that reads them. The members that store them only see
 * ciphertext and never hold a key: a storage node needs neither the keys nor the setting.
 *
 * <p>Three nodes: a storage node with no key (as a {@code legio-server} would be), and two
 * application nodes with the keys. The keys come from a {@link KeyProvider}: here
 * {@code KeyProvider.builder()} with keys drawn at random at start; in production
 * {@code KeyProvider.fromEnvironment()} ({@code LEGIO_KEY_<id>}, {@code LEGIO_KEY_CURRENT},
 * {@code LEGIO_HMAC_KEY}), a PKCS12 keystore, or keys fetched from Vault or a KMS. Never write a key in
 * the code.
 *
 * <p>What you should see: a record written by application A read by application B; the storage node
 * unable to read it (a map whose keys stay in clear fails with "encrypted"; with encrypted keys, it
 * does not even find the key, it stores an HMAC of it); after a key rotation on B, the old values
 * still readable and the new ones written with the new key, which A, without that key, refuses by
 * naming it; an encrypted file read back on the other node.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=encryption}.
 */
public final class EncryptionDemo {

    /** A value: any value Legio can serialize can be encrypted. */
    record Patient(String name, LocalDate birth, String diagnosis) {}

    private EncryptionDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("encryption");
    }

    public static void run(DemoOutput out) throws Exception {
        SecureRandom random = new SecureRandom();
        byte[] k2026 = randomKey(random);
        byte[] k2027 = randomKey(random);
        byte[] hmac = randomKey(random); // the HMAC key over map keys is never rotated
        KeyProvider before = KeyProvider.builder()
                .key("k2026", k2026)
                .current("k2026")
                .hmacKey(hmac)
                .build();
        // After the rotation: a new current key, the old one kept to read the values written with it.
        KeyProvider after = KeyProvider.builder()
                .key("k2026", k2026)
                .key("k2027", k2027)
                .current("k2027")
                .hmacKey(hmac)
                .build();

        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode storage = cluster.start(0); // no key, no encryption setting
            LegioNode appA = cluster.start(1, encrypted(before));
            LegioNode appB = cluster.start(2, encrypted(before));
            cluster.awaitMembers(3, storage, appA, appB);

            out.step("application A writes, application B reads");
            Map<String, Patient> patientsOnA = appA.memberMap("patients");
            Patient alice = new Patient("Alice Martin", LocalDate.of(1984, 3, 12), "asthma");
            patientsOnA.put("p-1", alice);
            Patient read = appB.<String, Patient>memberMap("patients").get("p-1");
            out.println("B reads p-1: " + read);
            Expect.that(alice.equals(read), "B reads what A wrote");
            appA.<String, String>memberMap("notes").put("n-1", "call back on Monday");

            out.step("the storage node holds the entries but cannot read them");
            Map<String, Object> patientsOnStorage = storage.memberMap("patients");
            out.printf(
                    "patients (keys encrypted too): storage finds p-1? %s; it counts %d entry, keyed by an HMAC",
                    patientsOnStorage.containsKey("p-1"), patientsOnStorage.size());
            Expect.that(!patientsOnStorage.containsKey("p-1"), "the storage node cannot find an encrypted key");
            try {
                Object note = storage.memberMap("notes").get("n-1");
                Expect.that(false, "the storage node cannot read an encrypted value, got " + note);
            } catch (LegioException refused) {
                out.println("notes (keys in clear): storage get(n-1) fails: " + refused.getMessage());
            }

            out.step("key rotation: B restarts with k2027 as current key, k2026 kept");
            appB.shutdown();
            appB = cluster.start(2, encrypted(after));
            cluster.awaitMembers(3, storage, appA, appB);
            Map<String, Patient> patientsOnB = appB.memberMap("patients");
            out.println("B reads p-1, written with k2026: " + patientsOnB.get("p-1"));
            Expect.that(alice.equals(patientsOnB.get("p-1")), "old values stay readable after the rotation");
            Patient bob = new Patient("Bob Durand", LocalDate.of(1990, 7, 1), "fracture");
            patientsOnB.put("p-2", bob);
            out.println("B writes p-2, with k2027");
            try {
                Object p2 = patientsOnA.get("p-2");
                Expect.that(false, "A, without k2027, cannot read p-2, got " + p2);
            } catch (LegioException missingKey) {
                out.println("A, not rotated yet, reads p-2: " + missingKey.getMessage());
            }
            out.println("(roll the new keys out to every application, then make k2027 current everywhere)");

            out.step("an encrypted file tree: blocks, sizes and paths encrypted");
            LegioFiles vaultOnA = LegioFiles.on(appA, "vault");
            byte[] report = "Bilan 2026 : 3 patients, 0 incident.\n".getBytes(StandardCharsets.UTF_8);
            vaultOnA.write("bilan.txt", new ByteArrayInputStream(report));
            String readOnB = new String(
                    LegioFiles.on(appB, "vault").newInputStream("bilan.txt").readAllBytes(), StandardCharsets.UTF_8);
            out.println("B reads vault/bilan.txt: " + readOnB.strip());
            Expect.that(readOnB.equals(new String(report, StandardCharsets.UTF_8)), "B reads the encrypted file");
            out.println("A lists vault/: " + vaultOnA.list(""));
        }
    }

    /** The settings of an application node: these maps and this file tree encrypted with {@code keys}. */
    private static UnaryOperator<LegioConfig.Builder> encrypted(KeyProvider keys) {
        return config -> config.keyProvider(keys)
                .map("patients", MapConfig.builder().encrypted(true).build())
                .map(
                        "notes",
                        MapConfig.builder().encrypted(true).encryptKeys(false).build())
                .storagePolicy("vault", FileTreeConfig.builder().encrypted(true).build());
    }

    private static byte[] randomKey(SecureRandom random) {
        byte[] key = new byte[KeyProvider.KEY_BYTES];
        random.nextBytes(key);
        return key;
    }
}
