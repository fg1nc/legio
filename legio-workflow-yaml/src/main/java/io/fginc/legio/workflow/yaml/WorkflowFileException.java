package io.fginc.legio.workflow.yaml;

import java.util.List;
import java.util.stream.Collectors;

/// What to correct in a file, or in the values given to its parameters.
public final class WorkflowFileException extends IllegalArgumentException {
    private static final long serialVersionUID = 1;

    /// One thing to correct.
    ///
    /// @param line line of the file, from 1, or 0 if it comes from elsewhere
    /// @param step step it concerns, or null
    /// @param message what is wrong and what is expected
    public record Problem(int line, String step, String message) implements java.io.Serializable {
        @Override
        public String toString() {
            String place = line == 0 ? "" : "line " + line;
            if (step != null) place += (place.isEmpty() ? "" : ", ") + "step '" + step + "'";
            return place.isEmpty() ? message : place + ": " + message;
        }
    }

    private final List<Problem> problems;

    WorkflowFileException(List<Problem> problems) {
        super(problems.stream().map(Problem::toString).collect(Collectors.joining("\n")));
        this.problems = List.copyOf(problems);
    }

    WorkflowFileException(int line, String step, String message) {
        this(List.of(new Problem(line, step, message)));
    }

    /// Everything found, in the order of the file. A step that reads a wrong step is not checked.
    public List<Problem> problems() {
        return problems;
    }
}
