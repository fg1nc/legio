package io.fginc.legio.operations;

import io.fginc.legio.operations.OperatorReports.Format;
import java.io.IOException;
import java.util.Map;

/**
 * Checks, submits and follows workflows described in YAML files, from outside the cluster. The servers read the file:
 * nothing of it is interpreted here. Submitting and following need fixed voters ({@code LEGIO_CP_VOTERS}).
 */
public interface WorkflowFiles {
    /**
     * Looks for what is wrong in a file, without computing or writing anything.
     *
     * @param file   text of the file, in YAML or in JSON, up to 1 MiB once encoded
     * @param values text of each parameter of the file, by name
     * @return the identifier of the workflow these values give. A file to correct is refused with everything found
     */
    String check(String file, Map<String, String> values, Format format) throws IOException, InterruptedException;

    /**
     * Submits the workflow. The same file with the same values gives the same receipt again.
     *
     * @throws io.fginc.legio.api.UnknownOutcomeException if it may have been accepted: send the same file again
     */
    String submit(String file, Map<String, String> values, Format format) throws IOException, InterruptedException;

    /** Where a workflow and each of its steps stand, with the reason of a failure. */
    String status(String id, Format format) throws IOException, InterruptedException;
}
