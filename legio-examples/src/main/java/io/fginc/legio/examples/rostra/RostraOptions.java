package io.fginc.legio.examples.rostra;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.examples.DemoOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/// Only the explicit LAN launch reads discovery settings. Never inherit server storage or identity.
record RostraOptions(boolean lan, boolean browser) {
    static RostraOptions parse(List<String> args) {
        boolean lan = false;
        boolean browser = true;
        for (String arg : args) {
            if (arg.equals("--lan") && !lan) lan = true;
            else if (arg.equals("--no-browser") && browser) browser = false;
            else throw new IllegalArgumentException("Usage: legio-demo rostra [--lan] [--no-browser]");
        }
        return new RostraOptions(lan, browser);
    }

    static LegioConfig lanConfig(Map<String, String> env) {
        if (!env.containsKey("LEGIO_TRUST_DIR")
                && env.getOrDefault("LEGIO_CLUSTER_SECRET", "").isBlank()) {
            throw new IllegalArgumentException(
                    "Rostra --lan nécessite LEGIO_TRUST_DIR ou le même LEGIO_CLUSTER_SECRET sur chaque poste (openssl rand -base64 32).");
        }
        var settings = new HashMap<String, String>();
        env.forEach((key, value) -> {
            if (key.startsWith("LEGIO_TLS_")
                    || key.startsWith("LEGIO_MULTICAST")
                    || List.of(
                                    "LEGIO_CLUSTER_SECRET",
                                    "LEGIO_TRUST_DIR",
                                    "LEGIO_PORT",
                                    "LEGIO_BIND_ADDRESS",
                                    "LEGIO_PUBLIC_ADDRESS",
                                    "LEGIO_SEEDS")
                            .contains(key)) {
                settings.put(key, value);
            }
        });
        return LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .environment(settings)
                .clusterName("legio-rostra")
                .persistIdentity(false)
                .banner(false)
                .partitionCount(31)
                .backupCount(1)
                .build();
    }

    static List<String> browserCommand(String osName, String url) {
        String os = osName.toLowerCase(Locale.ROOT);
        if (os.startsWith("windows")) return List.of("rundll32", "url.dll,FileProtocolHandler", url);
        return List.of(os.startsWith("mac") ? "open" : "xdg-open", url);
    }

    // Same launchers as legio-console. A missing desktop must not interrupt the HTTP listener.
    void openBrowser(String url, DemoOutput out) {
        if (!browser) return;
        String fallback = "Navigateur indisponible. Ouvre le lien ci-dessus.";
        try {
            var launcher = new ProcessBuilder(browserCommand(System.getProperty("os.name", ""), url))
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD);
            // Do not pass the cluster secret or TLS passwords to a desktop application.
            launcher.environment()
                    .keySet()
                    .removeIf(key -> key.toUpperCase(Locale.ROOT).startsWith("LEGIO_"));
            launcher.start().onExit().thenAccept(p -> {
                if (p.exitValue() != 0) out.println(fallback);
            });
        } catch (IOException | SecurityException unavailable) {
            out.println(fallback);
        }
    }
}
