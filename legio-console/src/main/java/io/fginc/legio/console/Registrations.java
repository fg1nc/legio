package io.fginc.legio.console;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.LegioNode;
import io.fginc.legio.reports.Json;

/** The jobs, schedules and services registered with {@link LegioNode#jobs()}, on the console's page. */
final class Registrations {

    /** Where the page reads {@link #list}. */
    static final String LIST = "/api/jobs";

    /** Where the page posts the id of a job to cancel. */
    static final String CANCEL = "/api/jobs/cancel";

    /** Where the page posts the id of a registration to remove. */
    static final String REMOVE = "/api/jobs/remove";

    private Registrations() {}

    /**
     * What this member may read, by id: {@code {"member":"<uuid>","jobs":[{"id":"closing","kind":"JOB","state":"RUNNING",
     * "attempts":1,"completedSteps":2,"steps":4,"dueMillis":0,"owner":"<uuid>"}]}}. {@code cron}, {@code owner} and
     * {@code error} are there when they have a value. {@code member} is the name the rights of a detached job use.
     */
    static Json list(LegioNode node) {
        Json json = new Json()
                .object()
                .field("member", node.localMember().uuid())
                .name("jobs")
                .array();
        for (ClusterJobs.Registration job : node.jobs().registrations()) {
            ClusterJobs.Status status = job.status();
            json.object()
                    .field("id", job.id())
                    .field("kind", job.kind().name())
                    .field("state", status.state().name())
                    .field("attempts", status.attempts())
                    .field("completedSteps", status.completedSteps())
                    .field("steps", status.steps())
                    .field("dueMillis", status.dueMillis());
            if (job.cron() != null) json.field("cron", job.cron());
            if (status.owner() != null) json.field("owner", status.owner());
            if (status.error() != null) json.field("error", status.error());
            json.end();
        }
        return json.end().end();
    }
}
