package io.fginc.legio.cli;

import io.fginc.legio.cli.LegioClient.Target;
import io.fginc.legio.operations.DurableSubmissions.DurableRequest;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** One parsed command of {@code legio}; {@link CommandSession} executes it. */
sealed interface Command {

    /** A null value means "read it from standard input". */
    record Put(Target map, String key, String value, Long ttlSeconds, boolean json) implements Command {}

    record Get(Target map, String key, boolean json) implements Command {}

    record Del(Target map, String key, boolean json) implements Command {}

    record Maps(boolean json) implements Command {}

    record Stats(String map, boolean json) implements Command {}

    record Page(Target map, boolean keys, String filter, int offset, int limit, boolean json) implements Command {}

    record Size(Target map) implements Command {}

    record Contains(Target map, String key) implements Command {}

    record Clear(Target map, boolean json) implements Command {}

    record PutIfAbsent(Target map, String key, String value) implements Command {}

    record Replace(Target map, String key, String value) implements Command {}

    /** {@code info}: the text table, or the JSON document when {@code json}. */
    record Info(boolean json) implements Command {}

    record Doctor(boolean json) implements Command {}

    /** {@code apps}: the deployed applications as a table, or the JSON document when {@code json}. */
    record Apps(boolean json) implements Command {}

    /** {@code undeploy <id>}. */
    record Undeploy(String application) implements Command {}

    /** {@code backup [name]}: a null {@code name} lets the server name it. */
    record Backup(String name, boolean json) implements Command {
        Backup(String name) {
            this(name, false);
        }
    }

    /** {@code restore <name>}. */
    record Restore(String name, boolean json) implements Command {
        Restore(String name) {
            this(name, false);
        }
    }

    /** {@code help}, {@code -h}, {@code --help}, when requested. */
    record Help(String topic) implements Command {
        Help() {
            this(null);
        }
    }

    @FunctionalInterface
    interface Operation {
        String run(LegioClient client) throws java.io.IOException, InterruptedException;
    }

    record Request(Operation operation, boolean json) implements Command {}

    @FunctionalInterface
    interface Feed {
        void follow(LegioClient client, Consumer<String> output) throws java.io.IOException, InterruptedException;
    }

    record Stream(Feed feed) implements Command {}

    record Shell() implements Command {}

    record Use(String map) implements Command {}

    record Quit() implements Command {}

    /** {@code --version}, {@code -V}. */
    record Version() implements Command {}

    record UseFiles(String tree) implements Command {}

    record Files(String action, String tree, String path, String target, boolean json) implements Command {}

    record Deploy(String id, java.nio.file.Path file, boolean json) implements Command {}

    /** {@code workflow check} or {@code workflow submit}: the text of a local file, and the values of its parameters. */
    record SendWorkflow(boolean submit, java.nio.file.Path file, Map<String, String> values, boolean json)
            implements Command {}

    /** {@code batch submit}: the code of {@code request} is known once the JARs are sent. */
    record SubmitBatch(DurableRequest request, List<java.nio.file.Path> jars, boolean json) implements Command {}
}
