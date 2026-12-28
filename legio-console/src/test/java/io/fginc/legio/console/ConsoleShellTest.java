package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.cli.CommandSession;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

class ConsoleShellTest {

    private final List<String> seen = new ArrayList<>();
    private final Captured lines = new Captured();

    @Command(name = "get", description = "read")
    final class Get implements ConsoleCommand {
        @Parameters(paramLabel = "<key>")
        String key;

        @Override
        public void run() {
            lines.out.println("value of " + key);
        }
    }

    @Command(name = "put", description = "write")
    final class Put implements ConsoleCommand {
        @Parameters(index = "0", paramLabel = "<key>")
        String key;

        @Parameters(index = "1..*", arity = "1..*", paramLabel = "<value>")
        List<String> value;

        @Option(names = "--ttl", paramLabel = "<s>")
        int ttl;

        @Override
        public void run() {
            seen.add(key + "=" + String.join(" ", value) + (ttl > 0 ? " ttl " + ttl : ""));
        }
    }

    @Command(name = "boom", aliases = "b", description = "fails")
    final class Boom implements ConsoleCommand {
        @Parameters(paramLabel = "<what>", arity = "0..1")
        String what;

        @Override
        public void run() throws IOException, ExecutionException {
            if ("class".equals(what)) {
                // what a task that a member cannot deserialize gives, seen from the caller
                throw new ExecutionException(new ClassNotFoundException("sample.Missing"));
            }
            if ("linkage".equals(what)) {
                throw new ExecutionException(new IllegalStateException(new NoClassDefFoundError("sample/Gone")));
            }
            if (what != null) {
                throw new IllegalArgumentException("bad " + what);
            }
            throw new IOException("disk on fire");
        }
    }

    private final ConsoleShell shell = new ConsoleShell(
            List.of(new CommandGroup("Map", new Get(), new Put()), new CommandGroup("Console", new Boom())),
            "Keys: none",
            lines.out);

    @Test
    void helpListsGroupsWithShortSynopsesAligned() {
        shell.execute("help");
        assertEquals(
                List.of(
                        "Commands:",
                        "  Map",
                        "    get <key>                         read",
                        "    put [--ttl=<s>] <key> <value>...  write",
                        "  Console",
                        "    boom [<what>]                     fails",
                        "help <command> or <command> --help: its arguments and options",
                        "Keys: none"),
                lines.lines());
    }

    @Test
    void helpOfACommandIsPicocliUsage() {
        shell.execute("help put");
        List<String> viaHelp = lines.lines();
        lines.clear();
        shell.execute("put --help");
        assertEquals(viaHelp, lines.lines());
        assertTrue(viaHelp.get(0).startsWith("Usage: put [--ttl=<s>] <key> <value>..."), viaHelp.get(0));
        assertTrue(
                viaHelp.stream().anyMatch(l -> l.contains("-h, --help") && l.contains("show this help")),
                viaHelp.toString());
    }

    @Test
    void wordsAreSplitOnSpacesExceptInDoubleQuotes() {
        shell.execute("  put   greeting   hello   big world  ");
        shell.execute("put --ttl 5 note \"two   spaces\" | not > a ; pipe");
        assertEquals(List.of("greeting=hello big world", "note=two   spaces | not > a ; pipe ttl 5"), seen);
        shell.execute("get   greeting");
        assertEquals(List.of("value of greeting"), lines.lines());
    }

    @Test
    void errorsAreReportedAndTheConsoleGoesOn() {
        shell.execute("");
        shell.execute("   ");
        shell.execute("nope");
        shell.execute("get");
        shell.execute("put k v --ttl x");
        shell.execute("b");
        shell.execute("boom thing");
        shell.execute("boom class");
        shell.execute("boom linkage");
        assertEquals(
                List.of(
                        "unknown command: nope, type help for the list of commands",
                        "get: Missing required parameter: '<key>'; usage: get <key>",
                        "put: Invalid value for option '--ttl': 'x' is not an int; usage: put [--ttl=<s>] <key> <value>...",
                        "boom failed: IOException: disk on fire",
                        "boom: bad thing",
                        "boom failed: a member cannot load class sample.Missing; every member must run the same"
                                + " version of Legio, and the classes of a task must be on its classpath or deployed"
                                + " with it",
                        "boom failed: a member cannot load class sample.Gone; every member must run the same"
                                + " version of Legio, and the classes of a task must be on its classpath or deployed"
                                + " with it"),
                lines.lines());
    }

    @Test
    void errorsAreRedWhenColored() {
        List<String> colored = new ArrayList<>();
        ConsoleOutput out = new ConsoleOutput(colored::add, true);
        new ConsoleShell(List.of(new CommandGroup("Map", new Get())), "", out).execute("nope");
        assertTrue(colored.get(0).startsWith("\u001b[31munknown command"), colored.get(0));
        assertEquals("\u001b[36mkey\u001b[0m", out.name("key"));
    }

    @Test
    void wordsSplitting() {
        assertEquals(List.of("a", "b c", "", "d\\e"), CommandSession.split(" a \"b c\" \"\" d\\\"e"));
        assertEquals(List.of("put", "k", "open quote"), CommandSession.split("put k \"open quote"));
    }
}
