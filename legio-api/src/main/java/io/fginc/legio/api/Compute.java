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
        /** A finite job, delayed or not. */
        JOB,
        /** A recurring schedule of any mode, see {@link Job#cron()}. */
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

    /**
     * A registration and its state.
     *
     * @param kind what was registered, {@code null} from {@link #job}: read it in {@link #jobs}
     * @param cron for {@link Kind#CRON}, when it runs: read it with {@link Schedule#parse}. {@code null} from
     *     {@link #job}, as the kind
     * @param dueMillis next due time in epoch milliseconds, or the one being run. Zero for work without one
     * @param error last recorded error. For a recurring schedule, that of the previous run
     */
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

    /**
     * One run of a recurring schedule.
     *
     * @param attempt number of the run, from 1. A missing number is a run that never started
     * @param dueMillis due time, in epoch milliseconds
     * @param startedMillis start, in epoch milliseconds. Zero when it was not recorded
     * @param endedMillis end, or when the loss of its member was noticed. Zero while it runs
     * @param member member that ran it
     * @param result what the task returned, as text. {@code null} for a null value, a run without a value or an
     *     omitted one
     * @param resultOmitted whether the task returned a value that is not kept: more than 4 KiB once serialized, or
     *     not readable by the member that answers
     * @param error why the run failed, up to 1,000 characters, otherwise {@code null}
     */
    record ScheduledRun(
            long attempt,
            long dueMillis,
            long startedMillis,
            long endedMillis,
            String member,
            String result,
            boolean resultOmitted,
            String error) {
        public ScheduledRun {
            Objects.requireNonNull(member, "member");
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

    /**
     * Run a deployed task once after a delay, at a fixed rate, with a fixed delay after each run, or on a UTC
     * calendar. Once registered, the task no longer needs this caller.
     *
     * <ul>
     *   <li>{@link Schedule#after} registers a {@link Kind#JOB}: follow it with {@link #job}, read it with
     *       {@link #result}, stop it with {@link #cancel}.
     *   <li>The other modes register a {@link Kind#CRON}: follow it with {@link #job} and {@link #runs}, stop it with
     *       {@link #cancel}, which keeps the ID and the last runs, or {@link #removeJob}, which frees them.
     * </ul>
     *
     * The same registration never runs twice at once in a connected cluster. A run that throws is recorded and the
     * schedule goes on. A run can be repeated after the loss of a member or a network cut: make the task idempotent.
     *
     * @return whether this call registered the task. After a lost answer, repeat the call: false says that the ID
     *     is taken, perhaps by the first call
     * @throws IllegalArgumentException for an invalid cron expression, on a member. A client receives HTTP 400
     * @throws UnsupportedCapabilityException without {@link Capabilities#SCHEDULE}
     */
    default boolean schedule(String id, Schedule when, Task task) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.SCHEDULE, null);
    }

    /**
     * The last 10 runs of a recurring schedule, oldest first, including the current one. Kept with the
     * registration, until {@link #removeJob}.
     *
     * @throws IllegalArgumentException on a member, for an unknown ID, a job or a service. A client receives HTTP 400
     * @throws UnsupportedCapabilityException without {@link Capabilities#SCHEDULE_RUNS}
     */
    default List<ScheduledRun> runs(String id) throws IOException, InterruptedException {
        throw new UnsupportedCapabilityException(Capabilities.SCHEDULE_RUNS, null);
    }

    boolean service(String id, Task task) throws IOException, InterruptedException;

    List<Job> jobs() throws IOException, InterruptedException;

    Job job(String id) throws IOException, InterruptedException;

    JobResult result(String id) throws IOException, InterruptedException;
    /** Cancel a finite job or a recurring schedule and retain its ID and terminal state. External effects can remain. */
    boolean cancel(String id) throws IOException, InterruptedException;

    /** Forget a registration, schedule or service. Reusing the ID can run a new job. */
    boolean removeJob(String id) throws IOException, InterruptedException;
}
