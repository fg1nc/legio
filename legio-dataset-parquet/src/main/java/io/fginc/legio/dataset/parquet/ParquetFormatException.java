package io.fginc.legio.dataset.parquet;

import java.io.IOException;

/**
 * A Parquet file that cannot be read safely: malformed, truncated, declaring more rows or bytes than
 * it holds, or larger than the {@link ParquetLimits} of the reader allow. The file is refused before
 * its declared sizes are allocated; the task that read it fails, the member goes on.
 *
 * <p>A file that is well formed but uses a feature this module does not read (nested columns, another
 * codec...) fails with a plain {@link IOException} instead.
 */
public final class ParquetFormatException extends IOException {

    private static final long serialVersionUID = 1L;

    /// A file refused for `message`.
    ///
    /// @param message explanation of the failure
    public ParquetFormatException(String message) {
        super(message);
    }

    /// A file refused for `message`, found while handling `cause`.
    ///
    /// @param message explanation of the failure
    /// @param cause underlying exception preserved for diagnosis
    public ParquetFormatException(String message, Throwable cause) {
        super(message, cause);
    }
}
