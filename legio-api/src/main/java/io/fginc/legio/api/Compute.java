package io.fginc.legio.api;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/** Plans run on the cluster. Task references select classes from a previously deployed application.
 * A null cursor starts a scan. A null result of a status lookup means that the id is unknown. */
public interface Compute {
    enum Aggregate {
        COUNT,
        SUM,
        AVG,
        MIN,
        MAX
    }

    enum Mutation {
        SET,
        APPEND,
        REMOVE
    }

    enum Target {
        ANY,
        ALL,
        MEMBER,
        KEY
    }

    enum Kind {
        JOB,
        CRON,
        SERVICE
    }

    enum CellType {
        TEXT,
        NUMBER,
        BOOLEAN,
        NULL
    }

    record Query(String map, String where, List<String> select, Aggregate aggregate, String field, String group) {
        public Query {
            Objects.requireNonNull(map, "map");
            Objects.requireNonNull(where, "where");
            select = List.copyOf(select);
            TextEntries.mapName(map);
            if (select.size() > 32 || select.stream().distinct().count() != select.size())
                throw new IllegalArgumentException("Invalid projection");
            if (aggregate == null
                    ? (field != null || group != null)
                    : (!select.isEmpty() || ((aggregate == Aggregate.COUNT) != (field == null))))
                throw new IllegalArgumentException("Invalid aggregate");
        }
    }

    record Cell(CellType type, String value) {
        public Cell {
            Objects.requireNonNull(type, "type");
        }
    }

    record Row(List<Cell> values) {
        public Row {
            values = List.copyOf(values);
        }
    }

    record Table(List<String> columns, List<Row> rows, String next) {
        public Table {
            columns = List.copyOf(columns);
            rows = List.copyOf(rows);
        }
    }

    record Description(String key, String value, int keyBytes, int valueBytes, boolean encrypted, String error) {
        public Description {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
        }
    }

    record Descriptions(List<Description> items, String next) {
        public Descriptions {
            items = List.copyOf(items);
        }
    }

    record Processor(Mutation mutation, String value) {
        public Processor {
            Objects.requireNonNull(mutation, "mutation");
            if ((mutation == Mutation.REMOVE) != (value == null))
                throw new IllegalArgumentException("Expected a value only for set and append");
        }
    }

    record Change(String key, String previous) {
        public Change {
            Objects.requireNonNull(key, "key");
        }
    }

    record Task(String application, String className) {
        public Task {
            Objects.requireNonNull(application, "application");
            Objects.requireNonNull(className, "className");
            if (application.isBlank() || className.isBlank())
                throw new IllegalArgumentException("Expected deployed application and task");
        }
    }

    record Destination(Target target, String member, String map, String key) {
        public Destination {
            Objects.requireNonNull(target, "target");
            if ((target == Target.MEMBER) != (member != null)
                    || (target == Target.KEY) != (map != null)
                    || (target == Target.KEY) != (key != null))
                throw new IllegalArgumentException("Invalid destination");
        }
    }

    record Answer(String member, String value) {}

    record Application(String id, int classes, long bytes, String deployedAt) {
        public Application {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(deployedAt, "deployedAt");
        }
    }

    /** Receipt for the original submission. Replaying the same definition changes only created. */
    record Receipt(String id, String definition, String acceptedAt, boolean created) {
        public Receipt {
            Objects.requireNonNull(id);
            Objects.requireNonNull(definition);
            java.time.Instant.parse(acceptedAt);
        }
    }

    /** A scalar rendered as text (possibly null), or a verified map reference without its rows. */
    record JobResult(String value, String outputMap, long entries) {
        public JobResult {
            if (outputMap == null ? entries != 0 : (outputMap.isBlank() || value != null || entries <= 0))
                throw new IllegalArgumentException("Invalid job result");
        }
    }

    record Job(
            String id,
            Kind kind,
            String cron,
            String state,
            String owner,
            long attempts,
            int completedSteps,
            int steps,
            long dueMillis,
            String error) {
        public Job {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(state, "state");
        }
    }

    /** The default projection is __key and this. Queries accept data paths and comparisons only. */
    Table query(Query plan, String cursor, int limit) throws IOException, InterruptedException;

    Descriptions describe(String map, String contains, String cursor, int limit)
            throws IOException, InterruptedException;

    Change executeOnKey(String map, String key, Processor processor) throws IOException, InterruptedException;

    List<Change> executeOnKeys(String map, List<String> keys, Processor processor)
            throws IOException, InterruptedException;

    List<Change> executeOnEntries(String map, Processor processor) throws IOException, InterruptedException;

    List<Application> applications() throws IOException, InterruptedException;

    boolean undeploy(String id) throws IOException, InterruptedException;

    List<Answer> execute(Task task, Destination destination) throws IOException, InterruptedException;

    boolean submit(String id, Task task) throws IOException, InterruptedException;

    /** Submit a deployed task. Readers and controllers are stable cluster member IDs.
     * On a lost receipt repeat the same ID, task and grants. Never choose a new ID to retry. */
    default Receipt submitDetached(String id, Task task, List<String> readers, List<String> controllers)
            throws IOException, InterruptedException {
        return submitDetached(id, task, readers, controllers, Duration.ofDays(1));
    }

    /** Retain the successful result for a whole number of milliseconds from 1 ms to 30 days. */
    Receipt submitDetached(String id, Task task, List<String> readers, List<String> controllers, Duration retention)
            throws IOException, InterruptedException;

    boolean schedule(String id, String cron, Task task) throws IOException, InterruptedException;

    boolean service(String id, Task task) throws IOException, InterruptedException;

    List<Job> jobs() throws IOException, InterruptedException;

    Job job(String id) throws IOException, InterruptedException;

    JobResult result(String id) throws IOException, InterruptedException;
    /** Cancel a finite job and retain its ID and terminal state. External effects can remain. */
    boolean cancel(String id) throws IOException, InterruptedException;

    /** Forget a registration, schedule or service. Reusing the ID can run a new job. */
    boolean removeJob(String id) throws IOException, InterruptedException;
}
