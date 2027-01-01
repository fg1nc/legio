package io.fginc.legio.cli;

import static io.fginc.legio.cli.CommandSession.audited;
import static io.fginc.legio.cli.CommandSession.format;
import static io.fginc.legio.cli.Option.*;
import static io.fginc.legio.cli.Syntax.command;
import static io.fginc.legio.cli.Syntax.group;

import io.fginc.legio.api.Administration;
import io.fginc.legio.api.Services;
import io.fginc.legio.operations.ComputeLines;
import io.fginc.legio.operations.DurableForm;
import io.fginc.legio.operations.DurableSubmissions;
import io.fginc.legio.operations.OperatorReports;
import io.fginc.legio.operations.ServiceLines;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** The commands of {@code legio}. Parsing, usage errors, help and completion all come from this table. */
final class Commands {
    private static final Set<Option> NONE = Set.of();
    private static final Set<Option> OUTPUT = Set.of(JSON);
    private static final Set<Option> FILES = ordered(TREE, JSON);
    private static final Set<Option> ONE_KEY = ordered(CONSISTENCY, REPLICATED, JSON);
    private static final Set<Option> CONDITIONAL = ordered(CONSISTENCY, JSON);
    private static final Set<Option> WHOLE_MAP = ordered(REPLICATED, JSON);
    private static final Set<Option> PAGE = ordered(OFFSET, LIMIT, REPLICATED, JSON);
    private static final Set<Option> BOUNDED = ordered(CAPACITY, JSON);
    private static final int TOPIC_CAPACITY = 128;
    private static final String SUBMIT =
            "Send a computation over the indices <from> to <to>, excluded. Repeat jar=<file>"
                    + " for each dependency, param.<name>=<value> for each parameter of the class and source=<name> for each"
                    + " copy it reads. Others: read=<member,...>, control=<member,...>, retain-ms=<n>, packets=<n>, bytes=<n>,"
                    + " packet-bytes=<n>.";

    private static final List<Syntax> COMMANDS = Stream.of(maps(), cluster(), structures(), data(), operations())
            .flatMap(List::stream)
            .toList();

    private static final List<Syntax> SHELL = List.of(
            command("use", "<map> [tree]", NONE, "Select a default map, or a file tree: use files <tree>", a -> {
                if (!a.shell()) throw new UsageException("use requires a shell");
                if (a.get(1) == null) return new Command.Use(a.map(0));
                if (!a.get(0).equals("files")) throw a.syntax().usage();
                return new Command.UseFiles(FileCommand.tree(a.get(1)));
            }),
            command("quit", "", NONE, "Leave the shell (alias: exit)", Commands::quit));

    /** What a shell completes. */
    static final List<String> NAMES = Stream.concat(
                    Stream.concat(COMMANDS.stream(), SHELL.stream()).map(Syntax::name), Stream.of("exit"))
            .toList();

    /** {@code legio} itself: without command, the shell. */
    static final Syntax LEGIO = group("", "", a -> new Command.Shell(), all());

    private Commands() {}

    private static List<Syntax> all() {
        var all = new ArrayList<>(COMMANDS);
        all.addAll(SHELL);
        all.add(command("exit", "", NONE, "Leave the shell", Commands::quit));
        all.add(command("shell", "", NONE, "Open the interactive shell (default)", a -> new Command.Shell()));
        return all;
    }

    private static List<Syntax> maps() {
        return List.of(
                command(
                        "put",
                        "<map> <key> <value>",
                        ordered(TTL, CONSISTENCY, REPLICATED, JSON),
                        "Store a value",
                        Commands::put),
                command("get", "<map> <key>", ONE_KEY, "Print the value", a -> {
                    return new Command.Get(a.target(), a.filled(1, "key"), a.json());
                }),
                command("del", "<map> <key>", ONE_KEY, "Remove the entry", a -> {
                    return new Command.Del(a.target(), a.filled(1, "key"), a.json());
                }),
                command("maps", "", OUTPUT, "List readable maps and their statistics", a -> {
                    return new Command.Maps(a.json());
                }),
                command("stats", "<map>", OUTPUT, "Show map statistics", a -> new Command.Stats(a.map(0), a.json())),
                command("keys", "<map> [filter]", PAGE, "List matching keys", a -> page(a, true)),
                command("list", "<map> [filter]", PAGE, "List matching entries", a -> page(a, false)),
                command("size", "<map>", WHOLE_MAP, "Print the number of entries", a -> new Command.Size(a.target())),
                command("contains", "<map> <key>", ONE_KEY, "Print true if present", a -> {
                    return new Command.Contains(a.target(), a.filled(1, "key"));
                }),
                command(
                        "putIfAbsent",
                        "<map> <key> <value>",
                        CONDITIONAL,
                        "Insert if absent, print whether stored",
                        a -> new Command.PutIfAbsent(a.target(), a.filled(1, "key"), a.get(2))),
                command(
                        "replace",
                        "<map> <key> <value>",
                        CONDITIONAL,
                        "Replace if present, print whether stored",
                        a -> new Command.Replace(a.target(), a.filled(1, "key"), a.get(2))),
                command("clear", "<map>", WHOLE_MAP, "Remove every entry (operator)", a -> {
                    return new Command.Clear(a.target(), a.json());
                }));
    }

    private static List<Syntax> cluster() {
        return List.of(
                command(
                        "log",
                        "[level] [domain]",
                        ordered(MEMBER, FOR),
                        "Show levels, reset, or set a domain temporarily",
                        LogCommand::parse),
                command("doctor", "", OUTPUT, "Check cluster health (read-only, 5 s timeout)", a -> {
                    return new Command.Doctor(a.json());
                }),
                command("info", "", ordered(JSON, CLUSTER), "Print the cluster state (text table, or JSON)", a -> {
                    return new Command.Info(a.json());
                }),
                group(
                        "apps",
                        "Print the deployed applications (text table, or JSON)",
                        a -> new Command.Apps(a.json()),
                        List.of(
                                command("apps list", "", OUTPUT, "", a -> new Command.Apps(a.json())),
                                command("apps deploy", "<jar> [id]", OUTPUT, "", Commands::deploy),
                                request("apps remove", "<id>", "", a -> {
                                    String id = a.get(0);
                                    return c -> String.valueOf(
                                            c.services().compute().undeploy(id));
                                }))),
                command("undeploy", "<id>", NONE, "Remove a deployed application from the cluster", a -> {
                    return new Command.Undeploy(a.filled(0, "application id"));
                }));
    }

    private static List<Syntax> structures() {
        return List.of(
                group(
                        "counter",
                        "Read or increment a signed counter",
                        null,
                        List.of(
                                request("counter get", "<name>", "", a -> {
                                    String name = a.structure();
                                    return c -> Long.toString(
                                            c.services().counter(name).get());
                                }),
                                request("counter add", "<name> <delta>", "", a -> {
                                    String name = a.structure();
                                    long delta = delta(a.get(1));
                                    return c -> Long.toString(
                                            c.services().counter(name).addAndGet(delta));
                                }))),
                group(
                        "set",
                        "Change a set or list it in sorted order",
                        null,
                        List.of(
                                request("set add", "<name> <value>", "", a -> {
                                    String name = a.structure();
                                    return c -> Boolean.toString(
                                            c.services().crdtSet(name).add(a.get(1)));
                                }),
                                request("set remove", "<name> <value>", "", a -> {
                                    String name = a.structure();
                                    return c -> Boolean.toString(
                                            c.services().crdtSet(name).remove(a.get(1)));
                                }),
                                request("set list", "<name>", "", a -> {
                                    String name = a.structure();
                                    return c -> ServiceLines.set(
                                            c.services().crdtSet(name).values(), a.json());
                                }))),
                group(
                        "queue",
                        "FIFO. Only poll accepts --wait",
                        null,
                        List.of(
                                queue("offer", "<name> <value>", BOUNDED, a -> {
                                    return queue -> Boolean.toString(queue.offer(a.get(1)));
                                }),
                                queue("poll", "<name>", ordered(CAPACITY, WAIT, JSON), a -> {
                                    var wait = Duration.ofSeconds(a.value(WAIT, 0));
                                    return queue -> string(queue.poll(wait), a.json());
                                }),
                                queue("peek", "<name>", BOUNDED, a -> queue -> string(queue.peek(), a.json())),
                                queue("size", "<name>", BOUNDED, a -> queue -> Integer.toString(queue.size())))),
                group(
                        "topic",
                        "Print the message sequence",
                        null,
                        List.of(request("topic publish", "<name> <value>", BOUNDED, "", a -> {
                            String name = a.structure();
                            int capacity = a.value(CAPACITY, TOPIC_CAPACITY);
                            return c -> Long.toString(
                                    c.services().topic(name, capacity).publish(a.get(1)));
                        }))),
                command("watch", "<map> [key]", OUTPUT, "Follow entry events until Ctrl-C", Commands::watch),
                command("subscribe", "<topic>", BOUNDED, "Follow topic messages until Ctrl-C", a -> {
                    String topic = a.structure();
                    int capacity = a.value(CAPACITY, TOPIC_CAPACITY);
                    return new Command.Stream((c, output) ->
                            follow(c.services().topic(topic, capacity).subscribe(), a.json(), output));
                }),
                request("id", "", "Generate a sortable identifier", a -> {
                    return c -> string(c.services().nextId(), a.json());
                }));
    }

    private static List<Syntax> data() {
        return List.of(
                command(
                        "backup",
                        "[name]",
                        OUTPUT,
                        "Back the persistent maps up under LEGIO_BACKUP_DIR of the server",
                        a -> new Command.Backup(a.get(0) == null ? null : a.filled(0, "backup name"), a.json())),
                command("restore", "<name>", OUTPUT, "Restore a backup into the persistent maps", a -> {
                    return new Command.Restore(a.filled(0, "backup name"), a.json());
                }),
                request(
                        "query",
                        "<map> <predicate>",
                        ordered(SELECT, AGGREGATE, GROUP_BY, JSON),
                        "Select or aggregate matching entries",
                        a -> {
                            String map = a.map(0);
                            return c -> ComputeLines.query(
                                    c.services().compute(),
                                    map,
                                    a.get(1),
                                    a.value(SELECT, null),
                                    a.value(AGGREGATE, null),
                                    a.value(GROUP_BY, null),
                                    a.json());
                        }),
                group(
                        "index",
                        "Manage transient secondary indexes",
                        null,
                        List.of(
                                index("add", "<map> <field> [hash|sorted]"),
                                index("list", "<map>"),
                                index("drop", "<map> <field>"))),
                file("trees", "", "List file trees"),
                file("ls", "[dir]", "List files"),
                file("stat", "<path>", "Show size, kind and modification time"),
                file("cat", "<path>", "Read up to 64 KiB of text"),
                file("rm", "<path>", "Delete a file or empty directory"),
                file("mv", "<from> <to>", "Move a file or directory"),
                file("mkdir", "<path>", "Create directories"),
                file("upload", "<local> <path>", "Stream a local file into the tree"),
                file("download", "<path> <local>", "Stream to a local file"));
    }

    private static List<Syntax> operations() {
        return List.of(
                view("members", "Members, roles and attributes"),
                view("partitions", "Primaries, backups and copy states"),
                view("migrations", "Copies in flight"),
                view("quorum", "Quorum policies and availability"),
                view("metrics", "Metrics on this node"),
                group(
                        "attribute",
                        "Public attribute of this member",
                        null,
                        List.of(
                                request("attribute get", "<key>", "", a -> {
                                    String key = attribute(a);
                                    return c -> c.reports().attribute(key, format(a.json()));
                                }),
                                request("attribute set", "<key> <value>", "", a -> {
                                    String key = attribute(a), value = a.filled(1, "attribute");
                                    return c -> audited(c, "attribute.set", () -> {
                                        c.services().admin().setAttribute(key, value);
                                        return string(value, a.json());
                                    });
                                }))),
                group(
                        "maintenance",
                        "Inspect, drain or resume a server. Stop and restart require READY",
                        null,
                        List.of(
                                request("maintenance status", "[uuid]", "", a -> {
                                    var status = OperatorReports.MaintenanceAction.STATUS;
                                    return c -> c.reports().maintenance(a.get(0), status, format(a.json()));
                                }),
                                maintenance("preview"),
                                maintenance("start"),
                                maintenance("resume"),
                                maintenance("stop"),
                                request(
                                        "maintenance restart",
                                        "<uuid> <generation>",
                                        ordered(HEAP, JSON),
                                        "Restart a supervised server, with another heap if given",
                                        a -> {
                                            String server = server(a), heap = a.value(HEAP, null);
                                            if (heap == null)
                                                return c -> c.reports()
                                                        .maintenance(
                                                                server,
                                                                OperatorReports.MaintenanceAction.RESTART,
                                                                format(a.json()));
                                            return c -> c.reports().restart(server, heap, format(a.json()));
                                        }))),
                request("state", "[ACTIVE|FROZEN|PASSIVE]", "Read or publish the cluster state", Commands::state),
                group(
                        "batch",
                        "Send durable batches, read and control detached batches",
                        null,
                        List.of(
                                request("batch freeze", "<map> <as=name>", "Copy a map for a batch", Commands::freeze),
                                command(
                                        "batch submit",
                                        "<id> <class> <from> <to> <output> <jar=file> [option=value]...",
                                        OUTPUT,
                                        SUBMIT,
                                        Commands::submit),
                                job(
                                        "batch status",
                                        "<id>",
                                        "Show what is saved and what a failure would cost",
                                        "batch-status"),
                                job("batch result", "<id>", "Show the output map", "result"),
                                job("batch remove", "<id>", "Release the identifier", "remove"),
                                job("batch open", "<id>", "Show state and revision", "batch"),
                                job("batch page", "<id> <revision> <index> <limit>", "Read rows", "batch-page"),
                                job("batch pause", "<id> <revision>", "Pause a batch", "batch-pause"),
                                job("batch resume", "<id> <revision>", "Resume a batch", "batch-resume"),
                                job("batch cancel", "<id> <revision>", "Cancel a batch", "batch-cancel"))),
                group(
                        "workflow",
                        "Check, submit and follow workflows described in YAML files",
                        null,
                        List.of(
                                command(
                                        "workflow check",
                                        "<file> [name=value]...",
                                        OUTPUT,
                                        "Show what is to correct in a file, with the values of its parameters",
                                        a -> workflow(a, false)),
                                command(
                                        "workflow submit",
                                        "<file> [name=value]...",
                                        OUTPUT,
                                        "Run a file. The same file with the same values runs once",
                                        a -> workflow(a, true)),
                                request("workflow status", "<id>", "Show where each step stands", a -> {
                                    a.requireText();
                                    return c -> c.workflows().status(a.get(0), format(a.json()));
                                }))),
                job("jobs", "", "List registrations and status", "jobs"),
                group(
                        "job",
                        "Manage a durable job",
                        null,
                        List.of(
                                job("job status", "<id>", "", "status"),
                                job("job result", "<id>", "", "result"),
                                job("job cancel", "<id>", "", "cancel"),
                                job("job remove", "<id>", "", "remove"),
                                job("job submit", "<id> <app> <class>", "", "submit"),
                                job(
                                        "job detach",
                                        "<id> <app> <class> [read=members] [control=members] [retain-ms=n]",
                                        "",
                                        "detach"))),
                group(
                        "cron",
                        "Register a UTC schedule",
                        null,
                        List.of(
                                job("cron list", "", "", "cron"),
                                job("cron add", "<id> <schedule> <app> <class>", "", "schedule"))),
                group(
                        "service",
                        "Register a service",
                        null,
                        List.of(
                                job("service list", "", "", "services"),
                                job("service start", "<id> <app> <class>", "", "service"))),
                command(
                        "task",
                        "<app> <class> <all|member|key> [uuid|map] [key]",
                        OUTPUT,
                        "Run a deployed task",
                        Commands::task),
                request("persistence", "", "Show the local recovery phase and journal", a -> {
                    return c -> c.reports().persistence(format(a.json()));
                }),
                group(
                        "dataset",
                        "Count map values or monitor job stages",
                        null,
                        List.of(
                                request("dataset run", "<map> [count|distinct]", "", Commands::count),
                                request("dataset jobs", "", "", a -> {
                                    return c -> c.reports()
                                            .datasets(null, format(a.json()))
                                            .body();
                                }),
                                request("dataset status", "<id>", "", a -> {
                                    a.requireText();
                                    return c -> c.reports()
                                            .datasets(a.get(0), format(a.json()))
                                            .body();
                                }),
                                command("dataset watch", "<id>", OUTPUT, "", Commands::watchDataset),
                                request("dataset outcome", "<id>", "", a -> {
                                    a.requireText();
                                    return c -> c.reports().outcome(a.get(0), format(a.json()));
                                }))),
                command("help", "[command]", NONE, "Print this help, or the options of a command", a -> {
                    return new Command.Help(a.get(0));
                }));
    }

    static String commands() {
        return table(COMMANDS);
    }

    static String shell() {
        return table(SHELL);
    }

    static String topic(String name) throws UsageException {
        Syntax command = LEGIO.verb(name);
        if (command == null) throw new UsageException("unknown command " + name);
        return command.help();
    }

    /** Candidates after {@code command}, except map names. */
    static List<String> complete(String command) {
        Syntax syntax = LEGIO.verb(command);
        if (syntax == null) return List.of();
        if (command.equals("help")) return NAMES;
        if (command.equals("state")) return List.of("ACTIVE", "FROZEN", "PASSIVE");
        var words = new ArrayList<String>();
        syntax.verbs().forEach(verb -> words.add(verb.word()));
        if (syntax.action() != null
                && syntax.arguments().isEmpty()
                && syntax.options().contains(JSON)) words.add(JSON.longName());
        return words;
    }

    static boolean startsWithMap(String command) {
        Syntax syntax = LEGIO.verb(command);
        return syntax != null && syntax.arguments().startsWith("<map>");
    }

    private static String table(List<Syntax> items) {
        return items.stream()
                .map(item -> "  %-23s  %s".formatted((item.name() + " " + item.synopsis()).strip(), item.description()))
                .collect(Collectors.joining("\n", "", "\n"));
    }

    private static Set<Option> ordered(Option... options) {
        return java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(List.of(options)));
    }

    /** Checks the arguments before anything reaches the server. */
    @FunctionalInterface
    private interface Check<T> {
        T operation(Arguments arguments) throws UsageException;
    }

    private static Syntax request(String name, String arguments, String description, Check<Command.Operation> check) {
        return request(name, arguments, OUTPUT, description, check);
    }

    private static Syntax request(
            String name, String arguments, Set<Option> options, String description, Check<Command.Operation> check) {
        return command(name, arguments, options, description, a -> new Command.Request(check.operation(a), a.json()));
    }

    private static Command put(Arguments a) throws UsageException {
        Integer ttl = a.value(TTL, null);
        String value = a.get(2);
        return new Command.Put(
                a.target(),
                a.filled(1, "key"),
                value.equals("-") ? null : value,
                ttl == null ? null : ttl.longValue(),
                a.json());
    }

    private static Command page(Arguments a, boolean keys) throws UsageException {
        String filter = a.get(1) == null ? "" : a.get(1);
        int offset = a.value(OFFSET, 0);
        int limit = a.value(LIMIT, 50);
        return new Command.Page(a.target(), keys, filter, offset, limit, a.json());
    }

    private static Command.Operation freeze(Arguments a) throws UsageException {
        String map = a.map(0);
        String name = a.get(1).startsWith("as=") ? a.get(1).substring(3) : "";
        if (name.isBlank()) throw a.syntax().usage();
        return c -> ComputeLines.frozenMap(DurableSubmissions.on(c.services()).freezeMap(map, name), a.json());
    }

    private static Command submit(Arguments a) throws UsageException {
        var options = new ArrayList<DurableForm.Option>();
        var keys = List.of("id", "class", "from", "to", "output");
        for (int i = 0; i < keys.size(); i++) options.add(new DurableForm.Option(keys.get(i), a.get(i)));
        var jars = new ArrayList<Path>();
        try {
            for (String text : a.operands().subList(keys.size(), a.operands().size())) {
                var option = DurableForm.Option.of(text);
                if (keys.contains(option.key()) || option.key().equals("code"))
                    throw a.syntax().usage();
                if (option.key().equals("jar")) jars.add(Path.of(option.value()));
                else options.add(option);
            }
            if (jars.isEmpty()) throw new UsageException("Expected jar=<file>");
            // The server names the code once it has the JARs. The other options are checked before sending them.
            options.add(new DurableForm.Option("code", "unsent"));
            return new Command.SubmitBatch(DurableForm.request(options), jars, a.json());
        } catch (IllegalArgumentException invalid) {
            throw new UsageException(invalid.getMessage());
        }
    }

    private static Command workflow(Arguments a, boolean submit) throws UsageException {
        Path file = Path.of(a.filled(0, "file"));
        var values = new LinkedHashMap<String, String>();
        for (String text : a.operands().subList(1, a.operands().size())) {
            int equals = text.indexOf('=');
            if (equals < 1) throw new UsageException("Expected name=value, not '" + text + "'");
            if (values.put(text.substring(0, equals), text.substring(equals + 1)) != null)
                throw new UsageException(text.substring(0, equals) + " is given twice");
        }
        return new Command.SendWorkflow(submit, file, values, a.json());
    }

    private static Command deploy(Arguments a) throws UsageException {
        Path jar = Path.of(a.get(0));
        if (jar.getFileName() == null) throw new UsageException("Expected JAR path");
        String id = a.get(1) != null ? a.get(1) : jar.getFileName().toString().replaceFirst("[.]jar$", "");
        if (id.isBlank()) throw new UsageException("Expected application id");
        return new Command.Deploy(id, jar, a.json());
    }

    private static long delta(String text) throws UsageException {
        try {
            return Long.parseLong(text);
        } catch (NumberFormatException e) {
            throw new UsageException("counter add expects a signed integer");
        }
    }

    @FunctionalInterface
    private interface QueueOperation {
        String run(Services.Queue queue) throws IOException, InterruptedException;
    }

    /** A queue operation must use the capacity chosen at creation. */
    private static Syntax queue(String verb, String arguments, Set<Option> options, Check<QueueOperation> check) {
        return request("queue " + verb, arguments, options, "", a -> {
            String name = a.structure();
            int capacity = a.value(CAPACITY, Integer.MAX_VALUE);
            var operation = check.operation(a);
            return c -> operation.run(c.services().queue(name, capacity));
        });
    }

    private static Command watch(Arguments a) throws UsageException {
        String map = a.map(0);
        if (map.equals(".") || map.equals("..")) throw new UsageException("invalid map name");
        String key = a.get(1) == null ? null : a.filled(1, "key");
        return new Command.Stream((c, output) -> follow(c.services().watch(map, key), a.json(), output));
    }

    private static void follow(Services.Feed feed, boolean json, Consumer<String> output)
            throws IOException, InterruptedException {
        try (feed) {
            while (!Thread.interrupted()) {
                var event = feed.poll();
                if (event != null) output.accept(ServiceLines.event(event, json));
            }
            throw new InterruptedException();
        }
    }

    private static Syntax index(String verb, String arguments) {
        return request("index " + verb, arguments, "", a -> {
            String map = a.map(0);
            String field = a.get(1) == null ? "" : a.get(1);
            String type = a.get(2) == null ? "hash" : a.get(2);
            return c -> ServiceLines.indexes(c.services(), map, verb, field, type, a.json());
        });
    }

    private static Syntax file(String name, String arguments, String description) {
        return command(name, arguments, FILES, description, a -> {
            String tree = a.value(TREE, null);
            return new Command.Files(
                    name,
                    tree == null ? null : FileCommand.tree(tree),
                    a.get(0) == null ? "" : a.get(0),
                    a.get(1),
                    a.json());
        });
    }

    private static Syntax view(String name, String description) {
        var view = OperatorReports.View.valueOf(name.toUpperCase(Locale.ROOT));
        return request(name, "", description, a -> c -> c.reports().cluster(view, format(a.json())));
    }

    private static String attribute(Arguments a) throws UsageException {
        if (a.get(0).isBlank()) throw new UsageException("empty attribute");
        return a.get(0);
    }

    private static Syntax maintenance(String verb) {
        var action = OperatorReports.MaintenanceAction.valueOf(verb.toUpperCase(Locale.ROOT));
        return request("maintenance " + verb, "<uuid> <generation>", "", a -> {
            String server = server(a);
            return c -> c.reports().maintenance(server, action, format(a.json()));
        });
    }

    /** The server and its generation, as {@code uuid@generation}. */
    private static String server(Arguments a) throws UsageException {
        a.requireText();
        if (!a.get(1).matches("[0-9]{1,19}")) throw a.syntax().usage();
        return a.get(0) + "@" + a.get(1);
    }

    private static Command.Operation state(Arguments a) throws UsageException {
        if (a.get(0) == null) return c -> c.reports().cluster(OperatorReports.View.STATE, format(a.json()));
        Administration.State state;
        try {
            state = Administration.State.valueOf(a.get(0).toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException unknown) {
            throw a.syntax().usage();
        }
        return c -> audited(c, "state." + state.name().toLowerCase(Locale.ROOT), () -> {
            c.services().admin().setClusterState(state);
            return string(state.name(), a.json());
        });
    }

    private static Syntax job(String name, String arguments, String description, String action) {
        return command(name, arguments, OUTPUT, description, a -> job(a, action));
    }

    private static Command job(Arguments a, String action) throws UsageException {
        a.requireText();
        return new Command.Request(
                c -> ComputeLines.jobs(c.services().compute(), action, a.operands(), a.json()), a.json());
    }

    private static Command task(Arguments a) throws UsageException {
        int count = switch (a.get(2)) {
            case "all" -> 3;
            case "member" -> 4;
            case "key" -> 5;
            default -> -1;
        };
        if (a.operands().size() != count) throw a.syntax().usage();
        return job(a, "task");
    }

    private static Command.Operation count(Arguments a) throws UsageException {
        String map = a.map(0);
        String name = a.get(1) == null ? "count" : a.get(1);
        if (!name.equals("count") && !name.equals("distinct")) throw a.syntax().usage();
        var action = name.equals("count")
                ? io.fginc.legio.operations.BatchOperations.Action.COUNT
                : io.fginc.legio.operations.BatchOperations.Action.DISTINCT;
        return c -> ComputeLines.count(
                io.fginc.legio.operations.BatchOperations.on(c.services()).count(map, action), a.json());
    }

    private static Command watchDataset(Arguments a) throws UsageException {
        a.requireText();
        return new Command.Stream((c, output) -> {
            while (true) {
                var progress = c.reports().datasets(a.get(0), format(a.json()));
                output.accept(progress.body());
                if (!progress.running()) break;
                Thread.sleep(1000);
            }
        });
    }

    private static Command quit(Arguments a) throws UsageException {
        if (!a.shell()) throw new UsageException(a.syntax().name() + " requires a shell");
        return new Command.Quit();
    }

    private static String string(String value, boolean json) {
        return json && value != null ? ServiceLines.quote(value) : value;
    }
}
