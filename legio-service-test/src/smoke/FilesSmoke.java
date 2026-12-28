import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import java.net.URI;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.spi.FileSystemProvider;
import java.util.UUID;

/// The Files module supplies NIO without compute, Dataset or Streaming.
final class FilesSmoke {
    public static void main(String[] args) throws Exception {
        var selected = new io.fginc.legio.spi.ServiceDirectory.Capability("files", 1);
        var other = new io.fginc.legio.spi.ServiceDirectory.Capability("stream", 1);
        var boot = ModuleLayer.boot();
        if (boot.findModule("io.fginc.legio." + args[0]).isEmpty()
                || boot.findModule("io.fginc.legio.stream").isPresent()
                || boot.findModule("io.fginc.legio.dataset").isPresent()
                || boot.findModule("io.fginc.legio.dataset.client").isPresent()
                || boot.findModule("io.fginc.legio.compute").isPresent()) {
            throw new AssertionError("Unexpected module graph for " + args[0] + ": " + boot);
        }
        var nio = FileSystemProvider.installedProviders().stream()
                .filter(p -> p.getScheme().equals("legio"))
                .map(p -> p.getClass().getModule().getName())
                .toList();
        if (!nio.equals(java.util.List.of("io.fginc.legio.files"))) {
            throw new AssertionError("Unexpected legio: providers " + nio);
        }

        try (var storage = LegioNode.start(config().build())) {
            storage.map("prices").put("apple", "3");
            try (var worker = LegioNode.start(config().service(selected).build())) {
                var services = worker.serviceDirectory();
                if (services.targets(selected).size() != 1
                        || !services.targets(other).isEmpty()
                        || !services.targets(ClusterExecutor.SERVICE).isEmpty()
                        || !services.targets(new io.fginc.legio.spi.ServiceDirectory.Capability("dataset", 1))
                                .isEmpty()
                        || !storage.serviceDirectory().targets(selected).isEmpty()) {
                    throw new AssertionError("Unexpected service activation");
                }
                Files.writeString(
                        io.fginc.legio.files.api.LegioFiles.on(worker, "docs").path("item"), "apple");
                if (!"apple".equals(Files.readString(item()))) throw new AssertionError("Missing file");
            }
            try {
                throw new AssertionError("File system survived the worker: " + item());
            } catch (FileSystemNotFoundException expected) {
                // The other node never opened a file system.
            }
            if (!"3".equals(storage.map("prices").get("apple"))) throw new AssertionError("Lost map");
        }
    }

    private static Path item() {
        return Path.of(URI.create("legio:/docs/item"));
    }

    private static LegioConfig.Builder config() {
        return LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .multicast(false)
                .persistIdentity(false)
                .partitionCount(17)
                .banner(false);
    }
}
