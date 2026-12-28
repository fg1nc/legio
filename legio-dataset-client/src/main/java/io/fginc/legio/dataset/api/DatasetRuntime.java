package io.fginc.legio.dataset.api;

import java.util.Iterator;
import java.util.List;

/**
 * Runs the code of stages on this node. The engine moves plans, records and results as bytes;
 * the runtime turns a stage's pipeline into code and runs it over records. The API provides the
 * Java runtime.
 *
 * <p>Called on a thread of the compute service. A runtime should let {@link InterruptedException}
 * (or the interrupt flag) end the task: that is how a cancelled job stops.
 */
public interface DatasetRuntime {

    /**
     * A task for the compute layer's runtime that, on the member that runs it, gives
     * {@code description} to {@link DatasetEngine#execute} and returns what it returns.
     */
    byte[] task(byte[] description);

    /**
     * Runs a stage's pipeline over one partition.
     *
     * @param inputs one iterator per input of the stage, in the order of {@link JobPlan.Stage#inputs()}
     * @param output receives the shuffle records or the result part of the partition
     * @return data the job carries back to its submitter, first result per partition kept (such as
     *         accumulator updates); {@code null} for none
     * @throws Exception thrown by the application's code: fails the job
     */
    byte[] run(byte[] pipeline, List<Iterator<Record>> inputs, RecordSink output) throws Exception;
}
