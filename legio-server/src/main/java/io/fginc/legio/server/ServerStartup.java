package io.fginc.legio.server;

import io.fginc.legio.reports.LauncherOptions;
import io.fginc.legio.reports.Setting;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Only known settings may appear in the banner. Never echo a command line or a secret file. */
final class ServerStartup {
    private ServerStartup() {}

    static Map<String, String> fields(LauncherOptions options, Map<String, String> env) {
        var fields = new LinkedHashMap<String, String>();
        fields.put("binary", binary());
        boolean supervised = options.own().contains("--supervise") || ServerSupervisor.supervised();
        String profile = env.containsKey("LEGIO_TRUST_DIR") ? "managed" : "default";
        fields.put("profiles", supervised ? profile + ", supervised" : profile);
        var configured = new ArrayList<String>();
        if (supervised) configured.add("--supervise");
        for (Setting setting : ServerCommandLine.LAUNCHER.settings()) {
            String name = setting.variable();
            if (name == null || !env.containsKey(name)) continue;
            String value = env.get(name).strip();
            switch (setting.kind()) {
                case SECRET, KEYS, FLAG -> {}
                case BOOLEAN, CHOICE ->
                    configured.add(setting.option() + "="
                            + List.of(setting.value().split("\\|")).stream()
                                    .filter(value::equalsIgnoreCase)
                                    .findFirst()
                                    .orElse("?"));
                case TEXT -> {
                    boolean number = setting.value().matches("<(n|port|size|ms|seconds|bytes|rows)>")
                            && value.matches("[0-9]{1,19}[kKmMgGtT]?");
                    configured.add(setting.option() + (number ? "=" + value : ""));
                }
            }
        }
        fields.put("options", configured.isEmpty() ? "defaults" : String.join(" ", configured));
        var memory = ServerSupervisor.memoryOptions(
                ManagementFactory.getRuntimeMXBean().getInputArguments());
        if (!memory.isEmpty()) fields.put("jvm", String.join(" ", memory));
        return fields;
    }

    private static String binary() {
        if (ServerSupervisor.PACKAGED != null) return ServerSupervisor.PACKAGED;
        try {
            var source = LegioServer.class.getProtectionDomain().getCodeSource();
            if (source == null) return "unknown";
            Path jar = Path.of(source.getLocation().toURI()).toRealPath();
            if (jar.getParent() != null && jar.getParent().endsWith("lib")) {
                Path script = jar.getParent()
                        .resolveSibling("bin")
                        .resolve(java.io.File.separatorChar == '/' ? "legio-server" : "legio-server.bat");
                if (Files.isRegularFile(script)) return script.toRealPath().toString();
            }
            return jar.toString();
        } catch (IOException | URISyntaxException | IllegalArgumentException ignored) {
            return "unknown";
        }
    }
}
