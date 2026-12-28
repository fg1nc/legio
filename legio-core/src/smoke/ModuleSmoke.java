import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MapConfig;
import io.fginc.legio.NearCacheConfig;
import io.fginc.legio.TlsConfig;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.PeerDirectoryProvider;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.spi.FileSystemProvider;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

final class ModuleSmoke {
    public static void main(String[] args) throws Exception {
        Module core = io.fginc.legio.LegioNode.class.getModule();
        if (!"io.fginc.legio".equals(core.getName())
                || !core.getDescriptor().exports().stream()
                        .map(java.lang.module.ModuleDescriptor.Exports::source)
                        .collect(Collectors.toSet())
                        .equals(Set.of("io.fginc.legio", "io.fginc.legio.spi", "io.fginc.legio.engine"))) {
            throw new AssertionError("Unexpected exports: " + core);
        }
        if (core.getDescriptor().requires().stream().anyMatch(r -> r.name().endsWith(".management"))) {
            throw new AssertionError("JVM sampling leaked into the minimal distribution");
        }
        for (String type : List.of("io.fginc.legio.api.protocol.MapLines", "io.fginc.legio.api.protocol.ServiceLines",
                "io.fginc.legio.operations.MapLines", "io.fginc.legio.operations.ServiceLines",
                "io.fginc.legio.internal.data.Replicas", "io.fginc.legio.internal.data.BufferEntry",
                "io.fginc.legio.JavaQueries", "io.fginc.legio.QuerySpec", "io.fginc.legio.internal.data.IndexedStore",
                "io.fginc.legio.Predicates", "io.fginc.legio.Aggregators", "io.fginc.legio.AttributePath",
                "io.fginc.legio.query.JavaQueryProvider", "io.fginc.legio.query.IndexedStore",
                "io.fginc.legio.LegioQueue", "io.fginc.legio.ReplicatedBuffer", "io.fginc.legio.CrdtSet",
                "io.fginc.legio.collections.Structures", "io.fginc.legio.collections.BufferCommands",
                "io.fginc.legio.ApplicationArchive", "io.fginc.legio.MemberQueries", "io.fginc.legio.JavaTaskRuntime",
                "io.fginc.legio.engine.TaskRuntime", "io.fginc.legio.compute.Jobs", "io.fginc.legio.compute.Deployments",
                "io.fginc.legio.Datasets", "io.fginc.legio.Streams", "io.fginc.legio.LegioFiles",
                "io.fginc.legio.StagePlanner", "io.fginc.legio.JavaDatasetRuntime", "io.fginc.legio.WindowOperator",
                "io.fginc.legio.engine.DatasetEngine", "io.fginc.legio.engine.StreamEngine", "io.fginc.legio.engine.FileEngine",
                "io.fginc.legio.api.Compute$Pipeline", "io.fginc.legio.api.Services$Files", "io.fginc.legio.api.Compute$Progress",
                "io.fginc.legio.operations.BatchOperations", "io.fginc.legio.operations.StreamingOperations",
                "io.fginc.legio.operations.FileAccess", "io.fginc.legio.dataset.api.Datasets", "io.fginc.legio.stream.api.Streams",
                "io.fginc.legio.raft.RaftProvider", "io.fginc.legio.raft.RaftNode", "io.fginc.legio.raft.RegistryMachine",
                "io.fginc.legio.internal.raft.RaftNode", "io.fginc.legio.internal.node.RegistryMachine",
                "io.fginc.legio.internal.raft.CpStructures", "io.fginc.legio.internal.raft.CpMaps",
                "io.fginc.legio.cp.ConsensusProvider", "io.fginc.legio.cp.CpMaps", "io.fginc.legio.cp.CpStructures",
                "io.fginc.legio.internal.store.DurablePartitionStore", "io.fginc.legio.internal.store.DiskBlockStore",
                "io.fginc.legio.internal.store.JournalRecords", "io.fginc.legio.persistence.LocalPersistence",
                "io.fginc.legio.persistence.DurablePartitionStore", "io.fginc.legio.persistence.DiskBlockStore",
                "io.fginc.legio.persistence.JournalRecords",
                "io.fginc.legio.spi.Keys", "io.fginc.legio.crypto.Keys", "io.fginc.legio.crypto.KeySources",
                "io.fginc.legio.Pem", "io.fginc.legio.pem.Pem", "io.fginc.legio.trust.ManagedProfile",
                "io.fginc.legio.internal.store.BackupFiles", "io.fginc.legio.backup.DirectoryArchive",
                "io.fginc.legio.files.api.LegioFiles")) {
            try {
                Class.forName(type, false, core.getClassLoader());
                throw new AssertionError("Optional type in storage distribution: " + type);
            } catch (ClassNotFoundException expected) {
                // Storage has only the core and the map API.
            }
        }
        if (FileSystemProvider.installedProviders().stream()
                .anyMatch(p -> p.getScheme().equals("legio"))) {
            throw new AssertionError("Unexpected legio: provider in the storage-only distribution");
        }

        for (var config : List.of(isolated().cpMemberCount(3).build(), isolated().cpVoters("A", "B", "C").build())) {
            try (var unexpected = LegioNode.start(config)) {
                throw new AssertionError("Consensus silently enabled without legio-raft");
            } catch (LegioException expected) {
                if (!expected.getMessage().contains("legio-raft")) throw expected;
            }
        }

        try (var node = LegioNode.start(isolated().build())) {
            if (node.cp().enabled() || !node.cp().groups().isEmpty()) throw new AssertionError("Unexpected CP groups");
            for (Runnable use : List.<Runnable>of(() -> node.backupMaps(Path.of("absent")),
                    () -> node.restoreMaps(Path.of("absent")))) {
                try {
                    use.run();
                    throw new AssertionError("Unexpected archive provider");
                } catch (LegioException expected) {
                    if (!expected.getMessage().contains("legio-backup")) throw expected;
                }
            }
            var info = node.info();
            if (io.fginc.legio.ClusterInfo.Renderer.find().isPresent() || !info.toString().startsWith("ClusterInfo[")
                    || !node.banner(true).startsWith("Legio ")) throw new AssertionError("Expected plain startup");
            var self = info.members().getFirst();
            try {
                node.jvmInfo(self.member().uuid(), self.generation()).get(2, java.util.concurrent.TimeUnit.SECONDS);
                throw new AssertionError("JVM readings without a sampler");
            } catch (java.util.concurrent.ExecutionException expected) {
                if (!(expected.getCause() instanceof LegioException e) || !e.getMessage().contains("legio-metrics"))
                    throw expected;
            }
            for (Runnable use : List.<Runnable>of(node::applications, node::compute, node::executor, node::jobs)) {
                try {
                    use.run();
                    throw new AssertionError("Unexpected compute provider");
                } catch (LegioException expected) {
                    if (!expected.getMessage().contains("legio-compute")) throw expected;
                }
            }
            for (Runnable use : List.<Runnable>of(() -> node.counter("n"), () -> node.memberSet("s"),
                    () -> node.memberReplicatedMap("r"), () -> node.memberQueue("q"), () -> node.memberTopic("t", 2))) {
                try {
                    use.run();
                    throw new AssertionError("Unexpected collections provider");
                } catch (LegioException expected) {
                    if (!expected.getMessage().contains("legio-collections")) throw expected;
                }
            }
            var map = node.map("plain");
            map.put("key", "value");
            var append = io.fginc.legio.MemberContext.textEdit(
                    new io.fginc.legio.api.Compute.Processor(io.fginc.legio.api.Compute.Mutation.APPEND, "!"));
            var previous = node.<String, String>memberMap("plain").executeOnKey("key", append);
            if (!"+value".equals(previous)) throw new AssertionError("Atomic edit lost previous value");
            var plain = node.<String, String>memberMap("plain");
            if (!plain.entrySet().equals(Set.of(java.util.Map.entry("key", "value!"))))
                throw new AssertionError("Raw scan requires a provider");
            for (Runnable use : List.<Runnable>of(() -> plain.values((k, v) -> true),
                    () -> plain.project((k, v) -> k), () -> io.fginc.legio.Projection.attribute("city"),
                    () -> node.changeIndex("plain", "city", MapConfig.IndexType.HASH))) {
                try {
                    use.run();
                    throw new AssertionError("Unexpected query provider");
                } catch (LegioException expected) {
                    if (!expected.getMessage().contains("legio-query")) throw expected;
                }
            }
            var entry = node.memberMap("plain").describe("key").orElseThrow();
            if (entry.error() == null || !entry.error().contains("legio-reports") || !entry.value().isEmpty())
                throw new AssertionError("Expected a missing renderer diagnostic");
            if (!"value!".equals(map.get("key"))) throw new AssertionError("Minimal node failed to read its own write");
        }

        missing("legio-persistence", isolated().persistentMaps("orders").persistenceDir(Path.of("orders")).build());
        missing("legio-persistence", isolated().fileStorage(LegioConfig.FileStorage.DISK)
                .fileStorageDir(Path.of("blocks")).build());
        missing("compute",isolated().service(io.fginc.legio.ClusterExecutor.SERVICE).build());
        missing("dataset",isolated().service(new Capability("dataset", 1)).build());
        missing("stream", isolated().service(new Capability("stream", 1)).build());
        missing("files",isolated().service(new Capability("files", 1)).build());
        missing("test.echo", isolated().service(new Capability("test.echo", 1)).build());
        missing("legio-query", isolated()
                .map("indexed", MapConfig.builder().index("city", MapConfig.IndexType.HASH).build())
                .build());
        unavailable("legio-nearcache", NearCacheConfig.DEFAULT::maxSize);
        unavailable("legio-nearcache", NearCacheConfig::builder);
        missing("legio-nearcache", isolated()
                .map("cached", MapConfig.builder().nearCache(NearCacheConfig.DEFAULT).build())
                .build());
        unavailable("legio-crypto", KeyProvider::builder);
        unavailable("legio-crypto", () -> KeyProvider.fromEnvironment(java.util.Map.of()));
        unavailable("legio-crypto", () -> KeyProvider.fromKeyStore(Path.of("absent"), new char[0], "id"));
        var keys = new KeyProvider() {
            public String currentKeyId() { return "id"; }
            public javax.crypto.SecretKey key(String id) { throw new AssertionError("Unexpected key lookup"); }
            public javax.crypto.SecretKey hmacKey() { throw new AssertionError("Unexpected key lookup"); }
        };
        missing("legio-crypto", isolated()
                .keyProvider(keys)
                .map("protected", MapConfig.builder().encrypted(true).build())
                .build());
        minimalTls();
    }

    private static void unavailable(String module, Runnable action) {
        try {
            action.run();
            throw new AssertionError("Loaded " + module + " in minimal member");
        } catch (IllegalStateException expected) {
            if (!expected.getMessage().contains(module)) throw expected;
        }
    }

    private static LegioConfig.Builder isolated() {
        return LegioConfig.builder()
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .persistIdentity(false);
    }

    private static void missing(String module, LegioConfig config) {
        try (var node = LegioNode.start(config)) {
            throw new AssertionError("Started without " + module + ": " + node.localMember());
        } catch (LegioException expected) {
            if (!expected.getMessage().contains(module)) throw expected;
        }
    }

    // The JDK stores work alone. Neither a requested file format nor peer authorization is optional.
    private static void minimalTls() throws Exception {
        Path profile = Files.createTempDirectory("legio-profile-");
        Path keys = profile.resolve("node.p12");
        Path trust = profile.resolve("trust.p12");
        Path properties = profile.resolve("node.properties");
        try {
            var keytool = Path.of(System.getProperty("java.home"), "bin", "keytool");
            int status = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", "member", "-keyalg", "EC",
                    "-dname", "CN=localhost", "-storetype", "PKCS12", "-keystore", keys.toString(),
                    "-storepass", "changeit", "-noprompt").inheritIO().start().waitFor();
            if (status != 0) throw new AssertionError("keytool failed: " + status);
            Files.copy(keys, trust);
            Files.writeString(properties, """
                    password=changeit
                    secret=module-smoke-only
                    id=managed
                    host=127.0.0.1
                    authority=https://localhost
                    lease=fixture
                    fingerprint=fixture
                    """);
            var password = "changeit".toCharArray();
            var tls = TlsConfig.builder().keyStore(keys, password).trustStore(trust, password).build();
            try (var node = LegioNode.start(isolated().tls(tls).build())) {
                node.memberMap("test").put("tls", "ok");
            }
            // Readable files so the missing decoder must be reported before any parsing.
            missing("legio-pem", isolated().tls(TlsConfig.builder().pem(keys, keys, trust).build()).build());
            try {
                isolated().trustedNode(profile).build();
                throw new AssertionError("Configured a managed member without legio-trust");
            } catch (IllegalArgumentException expected) {
                if (!expected.getMessage().contains("legio-trust")) throw expected;
            }
            try {
                PeerDirectoryProvider.managed(profile);
                throw new AssertionError("Opened a peer directory without legio-trust");
            } catch (IOException expected) {
                if (!expected.getMessage().contains("legio-trust")) throw expected;
            }
        } finally {
            Files.deleteIfExists(properties);
            Files.deleteIfExists(trust);
            Files.deleteIfExists(keys);
            Files.deleteIfExists(profile);
        }
    }
}
