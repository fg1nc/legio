package io.fginc.legio.compute;

import io.fginc.legio.engine.EngineHost.KeyValue;
import java.util.List;

/**
 * Runs user code on this node. The compute service moves tasks and results as bytes; the runtime
 * turns them into code and values. The compute module provides the Java runtime; other languages can come as
 * other implementations.
 *
 * <p>Called on a compute thread (virtual by default), never on a transport thread. A runtime
 * should let {@link InterruptedException} (or the interrupt flag) end the task: that is how a
 * cancelled task is stopped.
 */
interface TaskRuntime {

    /** Runs a serialized task and returns its serialized result ({@code null} for a null result). */
    byte[] call(byte[] task) throws Exception;

    /** Prepares a serialized partition function, to apply to the partitions of one sub-task. */
    PartitionFunction partitionFunction(byte[] function) throws Exception;

    /** Serializes an exception thrown by user code; {@code null} when it cannot be. */
    byte[] encodeError(Throwable error);

    /** A partition function ready to run. */
    @FunctionalInterface
    interface PartitionFunction {

        /** Applies the function to the live entries of one partition; returns the serialized result. */
        byte[] apply(List<KeyValue> entries) throws Exception;
    }
}
