package io.fginc.legio.spi;

import java.io.Serializable;

/**
 * Language adapter shipped as part of a task. Implementations and their dependencies belong
 * on each executing node. Return a value understood by the configured serializer.
 */
@FunctionalInterface
public interface TaskRuntime<R> extends Serializable {
    /// Runs the supplied source on the task member with its binary input. Return a result supported by the
    /// configured serializer.
    ///
    /// @param source program to evaluate using the selected language runtime
    /// @param input binary application payload supplied to the program
    /// @return the result to serialize back to the caller
    /// @throws Exception if the runtime cannot evaluate the task
    R execute(String source, byte[] input) throws Exception;
}
