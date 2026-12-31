package io.fginc.legio.workflow;

import java.util.ArrayList;
import java.util.List;

/// What a destination threw, without its messages, which can hold secrets. Leaves the member instead of the
/// original, which it neither names as its cause nor keeps.
final class DestinationException extends Exception {
    private static final long serialVersionUID = 1;
    private static final int MAX_CAUSES = 5;

    /// Whether trying again would give the same answer.
    private final boolean refusal;

    private DestinationException(String message, boolean refusal) {
        super(message);
        this.refusal = refusal;
    }

    boolean refusal() {
        return refusal;
    }

    static DestinationException refused(String destination, String reason) {
        return new DestinationException("Destination '" + destination + "' " + reason, true);
    }

    /// The sinks of Legio refuse with these exceptions a directory or an identifier already used.
    static DestinationException of(ExportDestination destination, Throwable failure) {
        String described;
        try {
            described = destination.describe(failure);
        } catch (RuntimeException | LinkageError unusable) {
            described = null;
        }
        boolean refusal = failure instanceof IllegalStateException || failure instanceof IllegalArgumentException;
        return new DestinationException(
                "Destination '" + destination.name() + "' " + (refusal ? "refuses" : "fails") + ": " + classes(failure)
                        + (described == null || described.isBlank() ? "" : ": " + described),
                refusal);
    }

    private static String classes(Throwable failure) {
        List<String> names = new ArrayList<>();
        for (var cause = failure; cause != null && names.size() < MAX_CAUSES; cause = cause.getCause()) {
            names.add(cause.getClass().getName());
        }
        return String.join(" caused by ", names);
    }
}
