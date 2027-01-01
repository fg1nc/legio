package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.reports.LauncherOptions.Launcher;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LauncherOptionsTest {

    private static final Launcher LAUNCHER = new Launcher(
            "legio-test",
            "A launcher",
            List.of("[options] [command]"),
            Stream.concat(
                            Setting.MEMBER.stream(),
                            Stream.of(
                                    Setting.own("--ui", null, "Page", "Serve the page"),
                                    Setting.own("--ui-port", "<port>", "Page", "Its port")))
                    .toList(),
            List.of("--seeds=10.0.0.5"));

    private static LauncherOptions parse(Map<String, String> env, String... args) {
        return LauncherOptions.parse(LAUNCHER, List.of(args), env);
    }

    private static String refused(String... args) {
        return assertThrows(IllegalArgumentException.class, () -> parse(Map.of(), args))
                .getMessage();
    }

    @Test
    void anOptionWinsOverItsVariableAndTheOthersStay() {
        var env = parse(
                        Map.of("LEGIO_SEEDS", "old", "LEGIO_ZONE", "z1"),
                        "--seeds",
                        "10.0.0.5:5701,10.0.0.6",
                        "--public-address=203.0.113.10",
                        "--insecure",
                        "--multicast=false")
                .environment();
        assertEquals("10.0.0.5:5701,10.0.0.6", env.get("LEGIO_SEEDS"));
        assertEquals("203.0.113.10", env.get("LEGIO_PUBLIC_ADDRESS"));
        assertEquals("true", env.get("LEGIO_INSECURE"));
        assertEquals("false", env.get("LEGIO_MULTICAST"));
        assertEquals("z1", env.get("LEGIO_ZONE"));
        var config = LegioConfig.builder().environment(env).build();
        assertEquals(List.of("10.0.0.5:5701", "10.0.0.6"), config.seeds());
        assertFalse(config.multicast());
    }

    @Test
    void optionsStopAtTheCommandWhichKeepsItsOwn() {
        var put = parse(Map.of(), "--port", "5800", "put", "--ttl=120", "--", "m", "--help", "@x", "\"a b\"");
        assertEquals(List.of("put", "--ttl=120", "--", "m", "--help", "@x", "\"a b\""), put.arguments());
        assertNull(put.information(false), "--help belongs to the command");
        // A boolean never takes the command for its value.
        assertEquals(
                List.of("members"), parse(Map.of(), "--insecure", "members").arguments());
        assertEquals(
                List.of("members"),
                parse(Map.of(), "--insecure", "--", "members").arguments());
        assertEquals(List.of(), parse(Map.of()).arguments());
        var page = parse(Map.of(), "--ui", "--ui-port", "8099", "--zone=a");
        assertEquals(List.of("--ui", "--ui-port=8099"), page.own());
        assertTrue(page.given("LEGIO_ZONE"));
        assertFalse(page.given("LEGIO_RACK"));
    }

    @Test
    void aWrongOptionIsRefusedWithItsName() {
        assertTrue(refused("--seed=x").contains("unknown option --seed; did you mean --seeds"), refused("--seed=x"));
        assertTrue(refused("--port").contains("--port"), refused("--port"));
        assertTrue(refused("--port=").contains("--port"), refused("--port="));
        assertTrue(refused("--port=1", "--port=2").contains("--port"));
        assertTrue(refused("--multicast=maybe").contains("--multicast"));
        assertTrue(refused("--ui=false").contains("--ui"));
        String choice = refused("--persistence-sync=sometimes");
        assertTrue(choice.contains("--persistence-sync") && choice.contains("always or interval or none"), choice);
    }

    @Test
    void aBadValueFoundByTheMemberNamesTheOption() {
        var options = parse(Map.of("LEGIO_ZONE", "a"), "--port=abc", "--multicast-port=1");
        var e = assertThrows(
                IllegalArgumentException.class, () -> LegioConfig.builder().environment(options.environment()));
        assertTrue(options.explain(e.getMessage()).startsWith("--port:"), options.explain(e.getMessage()));
        assertEquals("LEGIO_ZONE and --multicast-port", options.explain("LEGIO_ZONE and LEGIO_MULTICAST_PORT"));
    }

    @Test
    void secretsComeFromFilesAndNeverShow(@TempDir Path dir) throws Exception {
        Path secret = Files.writeString(dir.resolve("secret"), "a-secret-of-32-characters-or-more\n");
        var env = parse(
                        Map.of("LEGIO_CLUSTER_SECRET", "from-the-environment", "LEGIO_KEY_K1", "old"),
                        "--cluster-secret-file=" + secret,
                        "--key-file",
                        "k1=" + secret,
                        "--key-file",
                        "k2=" + secret)
                .environment();
        assertEquals("a-secret-of-32-characters-or-more", env.get("LEGIO_CLUSTER_SECRET"));
        assertEquals("a-secret-of-32-characters-or-more", env.get("LEGIO_KEY_k1"));
        assertEquals("a-secret-of-32-characters-or-more", env.get("LEGIO_KEY_k2"));
        assertFalse(env.containsKey("LEGIO_KEY_K1"), "the option replaces the key of the same id");

        for (String[] typed : new String[][] {
            {"--cluster-secret=never-shown"},
            {"--cluster-secret", "never-shown"},
            {"--cluster-secret"},
            {"--cluster-secre=never-shown"}
        }) {
            String message = refused(typed);
            assertFalse(message.contains("never-shown"), message);
            assertTrue(message.contains("--cluster-secret-file"), message);
        }
        var missing = parse(Map.of(), "--cluster-secret-file=" + dir.resolve("missing"));
        var e = assertThrows(IllegalArgumentException.class, missing::environment);
        assertTrue(missing.explain(e.getMessage()).startsWith("--cluster-secret-file: cannot read"), e.getMessage());
    }

    @Test
    void theHelpShowsTheCommonOptionsOrAll() {
        String common = parse(Map.of(), "--help").information(false);
        assertTrue(common.contains("--public-address=<host>"), common);
        assertTrue(common.contains("--multicast[=true|false]"), common);
        assertFalse(common.contains("--cp-members"), common);
        assertFalse(common.contains("\u001b"), "no color outside a terminal");
        assertTrue(common.contains("--help-all"), common);
        String all = parse(Map.of(), "--help-all").information(false);
        for (Setting setting : LAUNCHER.settings()) {
            assertTrue(all.contains(setting.option()), setting.option());
        }
        for (String line : all.lines().toList()) assertTrue(line.length() <= 100, line);
        assertFalse(all.contains("--cluster-secret "), all);
        assertTrue(parse(Map.of("LEGIO_LOG_COLOR", "always"), "-h")
                .information(false)
                .contains("\u001b["));
        assertFalse(parse(Map.of("NO_COLOR", "1"), "-h").information(true).contains("\u001b["));
    }

    @Test
    void theVersionStartsWithALineForScriptsThenShowsTheBanner() {
        String version = parse(Map.of(), "--version").information(false);
        assertTrue(version.lines().findFirst().orElseThrow().matches("legio-test \\S+"), version);
        assertTrue(
                version.lines().anyMatch(line -> line.startsWith("|   edition ") && line.contains("-  version  ")),
                version);
        assertTrue(
                version.lines().anyMatch(line -> line.startsWith("|   system ") && line.contains("-  runtime  ")),
                version);
        assertTrue(version.contains("\n|   built "), version);
        assertTrue(version.contains("S P Q R"), version);
        assertFalse(version.contains("\u001b"), "no color outside a terminal");
        assertTrue(parse(Map.of(), "--version").information(true).contains("\u001b["));
        assertFalse(
                parse(Map.of("NO_COLOR", "1"), "--version").information(true).contains("\u001b["));
    }

    /** The table cannot miss a setting: this map records every variable the configuration asks for. */
    @Test
    void everyVariableOfTheMemberHasItsOptionAndItsLineInTheReference() throws Exception {
        var read = new TreeSet<String>();
        Map<String, String> recorder = new AbstractMap<>() {
            @Override
            public String get(Object name) {
                read.add((String) name);
                // These two turn on the reading of the other keys and stores.
                return name.equals("LEGIO_TLS_KEYSTORE") || name.equals("LEGIO_TLS_TRUSTSTORE") ? "store.p12" : null;
            }

            @Override
            public Set<Entry<String, String>> entrySet() {
                return Set.of();
            }
        };
        LegioConfig.builder().environment(recorder);
        read.add("LEGIO_HMAC_KEY");
        read.add("LEGIO_KEY_");
        assertEquals(
                read, Setting.MEMBER.stream().map(Setting::variable).collect(Collectors.toCollection(TreeSet::new)));

        String reference = Files.readString(Path.of("../docs/reference/configuration.md"));
        String table = reference.substring(reference.indexOf("\n# Configuration"), reference.indexOf("\n## Logs"));
        for (String variable : read) {
            assertTrue(table.contains("`" + variable), variable + " is not in docs/reference/configuration.md");
        }
    }
}
