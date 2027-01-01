package io.fginc.legio.console;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.reports.LauncherOptions;
import io.fginc.legio.reports.LauncherOptions.Launcher;
import io.fginc.legio.reports.Setting;
import io.fginc.legio.reports.WebTheme;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The command line of {@code legio-console}: the options of any member, those of the console and of
 * its page, then a command.
 *
 * @param options what was given
 * @param data whether the command line explicitly requested a data member via {@code --data}
 * @param web the options of the page, null without {@code --ui}
 */
record ConsoleOptions(LauncherOptions options, boolean data, WebOptions web) {
    private static final String PAGE = "Web page";
    private static final String LITE_MEMBER = "LEGIO_LITE_MEMBER";

    /** The settings that only the console reads. */
    private static final List<Setting> CONSOLE = List.of(
            Setting.own(
                    "--data",
                    null,
                    "Identity and placement",
                    "Hold partitions and backups (same as --lite-member=false)"),
            Setting.own(WebOptions.UI, null, PAGE, "Open the shell and serve the local web page"),
            Setting.own("--ui-port", "<port>", PAGE, "Port of the page (default: a free one)"),
            Setting.own("--ui-bind", "<address>", PAGE, "Address the page listens on (default: loopback)"),
            Setting.choice("UI_THEME", WebTheme.choices(), PAGE, "Colors and fonts of the page (default: neutre)"),
            Setting.text("SQL_DATABASES", "<path>", PAGE, "File of the databases of SQL Studio"),
            Setting.own("--no-browser", null, PAGE, "Do not open the page in the browser"),
            Setting.text("CONSOLE_LOG", "<path>", Setting.OUTPUT, "Log file (default: legio-console.log)")
                    .shown(),
            Setting.choice("LOG_COLOR", "auto|always|never", Setting.OUTPUT, "Colors of the screen (default: auto)")
                    .shown(),
            Setting.bool(
                            "UPDATE_CHECK",
                            Setting.OUTPUT,
                            "Say in an interactive shell that a new version is out, asking"
                                    + " maven.getlegio.dev once a day (default: true)")
                    .shown(),
            Setting.text("FILE_TREE", "<name>", Setting.OUTPUT, "Tree of the file commands (default: demo)"));

    static final Launcher LAUNCHER = new Launcher(
            "legio-console",
            "A lite member by default. Use --data to hold partitions. The member leaves when the command or shell ends.",
            List.of(
                    "[options]                      open the shell",
                    "--trust-admin                  serve Trusted Nodes only (LEGIO_AUTHORITY_DIR)",
                    "[options] tui                  open the full-screen console",
                    "[options] --ui                 open the shell and the web page",
                    "[options] <command> [args...]  run one command; 'help' lists them"),
            Stream.concat(Setting.MEMBER.stream().map(ConsoleOptions::consoleDefault), CONSOLE.stream())
                    .toList(),
            List.of(
                    "--cluster-name=demo",
                    "--seeds=10.8.0.11 --public-address=10.8.0.13 --cluster-secret-file=cluster.secret",
                    "--data tui",
                    "members"));

    private static Setting consoleDefault(Setting setting) {
        if (!LITE_MEMBER.equals(setting.variable())) return setting;
        return Setting.bool("LITE_MEMBER", setting.group(), "Join without holding data (default: true)")
                .shown();
    }

    /** @throws IllegalArgumentException on a wrong option, with a message for the user */
    static ConsoleOptions parse(List<String> args, Map<String, String> env) {
        LauncherOptions options = LauncherOptions.parse(LAUNCHER, args, env);
        List<String> page = new ArrayList<>(options.own());
        boolean data = page.remove("--data");
        if (data && options.given(LITE_MEMBER)) {
            throw new IllegalArgumentException("--data and --lite-member set the same thing: give one");
        }
        if (page.isEmpty()) return new ConsoleOptions(options, data, null);
        if (!page.remove(WebOptions.UI)) {
            throw new IllegalArgumentException(page.getFirst().split("=", 2)[0] + " goes with --ui");
        }
        if (!options.arguments().isEmpty()) {
            throw new IllegalArgumentException("--ui opens the shell: no command with it");
        }
        page.addFirst(WebOptions.UI);
        return new ConsoleOptions(options, data, WebOptions.parse(page));
    }

    /** The console default applies before the environment, with explicit flags taking precedence. */
    LegioConfig config(Map<String, String> env) {
        boolean lite = !data && LegioConfig.Builder.booleanOf(LITE_MEMBER, env.getOrDefault(LITE_MEMBER, "true"));
        var builder = LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .computeWorker(!lite)
                .liteMember(true)
                .environment(env);
        if (data) builder.liteMember(false);
        return builder.build();
    }
}
