package io.fginc.legio.operations;

import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioException;
import java.io.IOException;
import java.util.List;
import java.util.Objects;

public interface BatchOperations {
    static BatchOperations on(Legio member) {
        return member.service(BatchOperations.class)
                .orElseThrow(
                        () -> new LegioException("Service dataset unavailable. Enable legio-dataset on the member"));
    }

    enum Action {
        COUNT,
        DISTINCT
    }

    record Count(String id, long count) {
        public Count {
            Objects.requireNonNull(id, "id");
        }
    }

    record Progress(String id, String actionId, String status, int done, int tasks, String error) {
        public Progress {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(actionId, "actionId");
            Objects.requireNonNull(status, "status");
        }
    }

    record Outcome(
            String status,
            String result,
            String expiresAt,
            String error,
            String outputMap,
            boolean externalEffectsPossible) {
        public Outcome {
            Objects.requireNonNull(status, "status");
        }
    }

    Count count(String map, Action action) throws IOException, InterruptedException;
    /** Return a published action id. Poll outcome on the submitting member for up to five minutes after completion. */
    String startDataset(String map, Action action) throws IOException, InterruptedException;

    List<Progress> datasets() throws IOException, InterruptedException;

    Progress dataset(String id) throws IOException, InterruptedException;

    Outcome outcome(String id) throws IOException, InterruptedException;

    boolean cancelDataset(String id) throws IOException, InterruptedException;
}
