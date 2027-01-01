package io.fginc.legio.cli;

import io.fginc.legio.api.Observation;
import io.fginc.legio.operations.ComputeLines;
import io.fginc.legio.operations.DurableSubmissions;
import io.fginc.legio.operations.LegioBanner;
import io.fginc.legio.operations.MapLines;
import io.fginc.legio.operations.OperatorReports.Format;
import io.fginc.legio.operations.ServiceLines;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.jline.terminal.Terminal;

/**
 * Command execution and state shared by both launchers. One session per shell, or per invocation
 * for a single command. Output and diagnostics are passed to their sinks without a final newline.
 */
public final class CommandSession {
    private final LegioClient client;
    private final Consumer<String> output;
    private final Consumer<String> error;
    private Terminal terminal;
    private boolean systemOutput;
    private boolean color;
    private boolean streamsAllowed = true;
    private String currentMap;
    private String tree = FileCommand.DEFAULT_TREE;
    private boolean finished;

    /// Starts a command session using the given client and separate consumers for output and diagnostics.
    ///
    /// @param client connection used to execute commands
    /// @param output consumer of successful command output
    /// @param error consumer of diagnostic messages
    public CommandSession(LegioClient client, Consumer<String> output, Consumer<String> error) {
        this.client = client;
        this.output = output;
        this.error = error;
    }

    /// Attach a terminal only for interactive input. Scripts and single commands use process signals.
    ///
    /// @param terminal terminal providing interactive input
    public void terminal(Terminal terminal) {
        this.terminal = terminal;
    }

    /** Output goes to the process's stdout, which can be a terminal even for a single command. */
    public void systemOutput() {
        systemOutput = true;
    }

    /** Colors the banner of {@code --version}. */
    void color() {
        color = true;
    }

    /** For front ends that buffer a command's entire output before sending a response. */
    public void disableStreams() {
        streamsAllowed = false;
    }

    /// {@return the interactive prompt, including the selected map when one is active}
    public String prompt() {
        return currentMap == null ? "legio> " : "legio:" + currentMap + "> ";
    }

    /// Null until the first successful `use`.
    ///
    /// @return the selected map name, or `null` before the first selection
    public String currentMap() {
        return currentMap;
    }

    /// {@return whether the user ended this session or the current thread was interrupted}
    public boolean finished() {
        return finished || Thread.currentThread().isInterrupted();
    }

    /// Tests whether this session recognizes the command name or accepts it as an option.
    ///
    /// @param name candidate command or option
    /// @return whether the session accepts the requested command or option
    public boolean handles(String name) {
        return Commands.NAMES.contains(name) || name.startsWith("-");
    }

    /// {@return command and shell usage text for display in an interactive session}
    public String help() {
        return "Commands:\n" + Commands.commands() + Commands.shell()
                + "\nUse double quotes around words containing spaces. Tab completes commands and map names.";
    }

    /// JLine filters the returned candidates by prefix. Only ask the cluster in map position.
    ///
    /// @param words command tokens in input order
    /// @param wordIndex zero-based position of the token being completed
    /// @return candidates for the selected token
    public List<String> complete(List<String> words, int wordIndex) {
        if (wordIndex == 0) return Commands.NAMES;
        if (wordIndex != 1 || words.isEmpty()) return List.of();
        String command = words.getFirst();
        return Commands.startsWithMap(command) ? completeMaps() : Commands.complete(command);
    }

    /// Completion is optional. Only commands report connection or rights errors.
    ///
    /// @return the map names available for interactive completion
    public List<String> completeMaps() {
        try {
            return client.services().observe().mapNames();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException ignored) {
            return List.of();
        }
        return List.of();
    }

    /// Execute a line inside a shell. Never consume subsequent commands as a value.
    ///
    /// @param words command tokens in input order
    /// @return the exit status to report for this command
    public ExitCode execute(List<String> words) {
        return execute(words, null);
    }

    /// With a non-null input stream, run a single command and allow `put map key -`.
    ///
    /// @param words command tokens in input order
    /// @param stdin optional input supplying the value of a single command
    /// @return the exit status to report for this command
    public ExitCode execute(List<String> words, InputStream stdin) {
        if (words.isEmpty() && stdin == null) return ExitCode.OK;
        try {
            return execute(CommandLineParser.local(words, stdin == null, stdin == null ? currentMap : null), stdin);
        } catch (UsageException e) {
            return usage(e.getMessage());
        }
    }

    ExitCode execute(Command command, InputStream stdin) {
        try {
            return switch (command) {
                case Command.UseFiles use -> {
                    tree = use.tree();
                    yield ExitCode.OK;
                }
                case Command.Files files -> {
                    if (!streamsAllowed
                            && (files.action().equals("upload")
                                    || files.action().equals("download")))
                        yield usage("Use the web file picker for local transfers");
                    yield print(FileCommand.run(client, files, tree));
                }
                case Command.Use use -> {
                    currentMap = use.map();
                    yield ExitCode.OK;
                }
                case Command.Stream stream -> {
                    if (!streamsAllowed) yield usage("run streaming commands in a terminal outside the web console");
                    Consumer<String> lines = line -> output.accept(forTerminal(line));
                    if (terminal == null) stream.feed().follow(client, lines);
                    else LineEditor.follow(terminal, stream.feed(), client, lines);
                    yield ExitCode.OK;
                }
                case Command.Request request -> {
                    String result = request.operation().run(client);
                    if (result != null) yield print(result);
                    if (request.json()) print("null");
                    yield ExitCode.ABSENT;
                }
                case Command.Quit quit -> {
                    finished = true;
                    yield ExitCode.OK;
                }
                case Command.Shell shell -> usage("shell is a launcher command");
                case Command.Help help -> print(help.topic() == null ? help() : Commands.topic(help.topic()));
                case Command.Version version -> {
                    // Not print: it would escape the banner's own colors on a terminal.
                    output.accept(LegioBanner.version("legio", BuildInfo.VERSION, color));
                    yield ExitCode.OK;
                }
                case Command.Put put -> {
                    if (put.value() == null && stdin == null) yield usage("put - requires a single command");
                    String value = put.value() == null ? readValue(stdin) : put.value();
                    if (put.ttlSeconds() == null)
                        put.map().view(client.services()).put(put.key(), value);
                    else
                        put.map()
                                .partitioned(client.services())
                                .put(put.key(), value, java.time.Duration.ofSeconds(put.ttlSeconds()));
                    yield put.json() ? print("true") : ExitCode.OK;
                }
                case Command.Get get -> {
                    var value = get.map().view(client.services()).get(get.key());
                    if (value == null) yield absent(get.json());
                    yield print(formatValue(value, get.json()));
                }
                case Command.Del del -> {
                    if (del.map().view(client.services()).remove(del.key()) == null) yield absent(del.json());
                    yield del.json() ? print("true") : ExitCode.OK;
                }
                case Command.Maps maps ->
                    print(MapLines.maps(client.services().observe().maps(), maps.json()));
                case Command.Stats stats ->
                    print(MapLines.stats(
                            stats.map(), client.services().observe().stats(stats.map()), stats.json()));
                case Command.Page page -> {
                    var kind =
                            page.map().replicated() ? Observation.MapKind.REPLICATED : Observation.MapKind.PARTITIONED;
                    var columns = page.keys() ? Observation.Columns.KEYS : Observation.Columns.ENTRIES;
                    var listing = client.services()
                            .observe()
                            .page(page.map().name(), kind, columns, page.filter(), page.offset(), page.limit());
                    yield print(MapLines.page(listing, page.json()));
                }
                case Command.Size size ->
                    print(Integer.toString(size.map().view(client.services()).size()));
                case Command.Contains test ->
                    print(Boolean.toString(test.map().view(client.services()).containsKey(test.key())));
                case Command.PutIfAbsent put ->
                    print(Boolean.toString(
                            put.map().partitioned(client.services()).putIfAbsent(put.key(), put.value())));
                case Command.Replace replace ->
                    print(Boolean.toString(
                            replace.map().partitioned(client.services()).replace(replace.key(), replace.value())));
                case Command.Clear clear -> {
                    clear.map().view(client.services()).clear();
                    yield clear.json() ? print("true") : ExitCode.OK;
                }
                case Command.Info info -> print(client.reports().info(format(info.json())));
                case Command.Doctor doctor -> {
                    var report = Doctor.collect(client, java.time.Duration.ofSeconds(5));
                    print(report.render(doctor.json()));
                    yield report.code();
                }
                case Command.Deploy deploy -> {
                    if (!streamsAllowed) yield usage("Use a terminal to deploy a local JAR");
                    yield print(ServiceLines.deployment(
                            deploy.id(), client.services().admin().deploy(deploy.id(), deploy.file()), deploy.json()));
                }
                case Command.SubmitBatch batch -> {
                    if (!streamsAllowed) yield usage("Use a terminal to send a local JAR");
                    var batches = DurableSubmissions.on(client.services());
                    String code = batches.freezeCode(batch.jars().toArray(java.nio.file.Path[]::new));
                    var receipt = batches.submitDurable(batch.request().withCode(code));
                    yield print(ComputeLines.receipt(receipt, batch.json()));
                }
                case Command.SendWorkflow workflow -> {
                    if (!streamsAllowed) yield usage("Use a terminal to send a local file");
                    String file;
                    try {
                        file = java.nio.file.Files.readString(workflow.file());
                    } catch (CharacterCodingException e) {
                        yield usage(workflow.file() + " is not UTF-8 text");
                    }
                    var workflows = client.workflows();
                    yield print(
                            workflow.submit()
                                    ? workflows.submit(file, workflow.values(), format(workflow.json()))
                                    : workflows.check(file, workflow.values(), format(workflow.json())));
                }
                case Command.Apps apps -> {
                    String result = ComputeLines.applications(
                            client.services().compute().applications(), apps.json());
                    yield result.isEmpty() ? ExitCode.OK : print(result);
                }
                case Command.Undeploy undeploy ->
                    client.services().compute().undeploy(undeploy.application()) ? ExitCode.OK : ExitCode.ABSENT;
                case Command.Backup backup ->
                    print(audited(
                            client,
                            "persistence.backup",
                            () -> ServiceLines.backup(
                                    client.services().admin().backupMaps(backup.name()), backup.json())));
                case Command.Restore restore ->
                    print(audited(
                            client,
                            "persistence.restore",
                            () -> ServiceLines.backup(
                                    client.services().admin().restoreMaps(restore.name()), restore.json())));
            };
        } catch (UsageException e) {
            return usage(e.getMessage());
        } catch (IOException e) {
            return failed(e);
        } catch (io.fginc.legio.api.LegioException | ClassCastException e) {
            if (e.getCause() instanceof IOException io) return failed(io);
            if (e.getCause() instanceof InterruptedException) {
                Thread.currentThread().interrupt();
                error.accept("legio: interrupted");
            } else error.accept("legio: " + e.getMessage());
            return ExitCode.SERVER;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            error.accept("legio: interrupted");
            return ExitCode.SERVER;
        } catch (RuntimeException e) {
            error.accept("legio: " + (e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage()));
            return ExitCode.SERVER;
        }
    }

    private ExitCode failed(IOException e) {
        LegioClient.Failure failure = client.describe(e);
        error.accept("legio: " + failure.message());
        return failure.code();
    }

    static Format format(boolean json) {
        return json ? Format.JSON : Format.TEXT;
    }

    @FunctionalInterface
    interface Operation {
        String run() throws IOException, InterruptedException;
    }

    static String audited(LegioClient client, String action, Operation command)
            throws IOException, InterruptedException {
        boolean accepted = false;
        try {
            var result = command.run();
            accepted = true;
            return result;
        } finally {
            client.audit(action, accepted);
        }
    }

    private ExitCode absent(boolean json) {
        if (json) print("null");
        return ExitCode.ABSENT;
    }

    /** Preserve piped values byte for byte. Never let a stored control sequence drive a terminal. */
    private String formatValue(String text, boolean json) {
        boolean escape = terminal != null
                || (systemOutput && text.chars().anyMatch(Character::isISOControl) && LineEditor.outputIsTerminal());
        if (!json && !escape) return text;
        var out = new StringBuilder();
        if (json) out.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (json && (c == '"' || c == '\\')) out.append('\\');
            if (c < 32 || (escape && Character.isISOControl(c))) {
                out.append("\\u").append(java.util.HexFormat.of().toHexDigits(c));
            } else {
                out.append(c);
            }
        }
        if (json) out.append('"');
        return out.toString();
    }

    private ExitCode usage(String message) {
        error.accept("legio: " + message + "\nRun 'legio help' for usage.");
        return ExitCode.USAGE;
    }

    /** Every result goes through here: a stored control sequence never drives the terminal. */
    private ExitCode print(String value) {
        output.accept(forTerminal(value));
        return ExitCode.OK;
    }

    /**
     * {@code text} with its control characters other than line feed and tab written {@code \u001b}
     * when the output is a terminal, unchanged otherwise: a listing, a polled message or a file shown
     * on a terminal cannot move its cursor, retitle its window or write to its clipboard.
     */
    private String forTerminal(String text) {
        if (text.chars().noneMatch(CommandSession::control)) return text;
        if (terminal == null && !(systemOutput && LineEditor.outputIsTerminal())) return text;
        var out = new StringBuilder(text.length() + 16);
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (control(c)) out.append("\\u").append(java.util.HexFormat.of().toHexDigits(c));
            else out.append(c);
        }
        return out.toString();
    }

    private static boolean control(int c) {
        return Character.isISOControl(c) && c != '\n' && c != '\t';
    }

    private static String readValue(InputStream in) throws UsageException {
        String value;
        try {
            value = StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(in.readAllBytes()))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new UsageException("standard input is not UTF-8 text");
        } catch (IOException e) {
            throw new UsageException("cannot read standard input: " + e.getMessage());
        }
        if (value.endsWith("\r\n")) return value.substring(0, value.length() - 2);
        if (value.endsWith("\n")) return value.substring(0, value.length() - 1);
        return value;
    }

    /// Split on whitespace outside double quotes. Backslashes and shell operators are literal.
    ///
    /// @param line text of the command to tokenize
    /// @return the parsed command tokens with quoting resolved
    public static List<String> split(String line) {
        List<String> words = new ArrayList<>();
        StringBuilder word = new StringBuilder();
        boolean inWord = false;
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                quoted = !quoted;
                inWord = true;
            } else if (Character.isWhitespace(c) && !quoted) {
                if (inWord) {
                    words.add(word.toString());
                    word.setLength(0);
                    inWord = false;
                }
            } else {
                word.append(c);
                inWord = true;
            }
        }
        if (inWord) {
            words.add(word.toString());
        }
        return words;
    }
}
