package io.fginc.legio.spi;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;

/** Opens the transport of a node. */
@FunctionalInterface
public interface TransportFactory {

    /**
     * Where and how to listen.
     *
     * @param bindAddress     local address to listen on ({@code 0.0.0.0} for all)
     * @param port            first port to try
     * @param autoIncrement   try the next ports (up to +100) when {@code port} is taken
     * @param connectTimeout  limit for opening a connection to another node, handshakes included
     * @param writeTimeout    how long a write to another node may go without progress before its
     *                        connection is closed; the next request opens a new one
     * @param security        TLS and cluster secret the links must use; see {@link TransportSecurity}
     * @param maxMessageBytes largest payload, request or response, the transport sends or accepts;
     *                        a peer announcing a larger one is refused before anything is allocated
     *                        for it. Between {@link #MIN_MESSAGE_BYTES} and {@link #MAX_MESSAGE_BYTES}
     */
    record Settings(
            String bindAddress,
            int port,
            boolean autoIncrement,
            Duration connectTimeout,
            Duration writeTimeout,
            TransportSecurity security,
            int maxMessageBytes) {

        /**
         * Default {@code maxMessageBytes}, 64 MiB. Legio cuts what grows with the data (partition
         * copies, listings, batches, shuffles) into pieces of a few MiB; what goes whole is one
         * entry, one task with its result, one CP command, and this leaves room for them.
         */
        public static final int DEFAULT_MESSAGE_BYTES = 64 << 20;

        /**
         * Smallest {@code maxMessageBytes}, 16 MiB: a file block (4 MiB) and the pieces Legio cuts
         * (at most 8 MiB, a query answer) always fit.
         */
        public static final int MIN_MESSAGE_BYTES = 16 << 20;

        /** Largest {@code maxMessageBytes}, 1 GiB. */
        public static final int MAX_MESSAGE_BYTES = 1 << 30;

        /** Default {@code writeTimeout}, 5 seconds. */
        public static final Duration DEFAULT_WRITE_TIMEOUT = Duration.ofSeconds(5);

        /// Validates the message size limit and captures the transport's timeout and security settings.
        ///
        /// @param bindAddress local address to listen on (`0.0.0.0` for all)
        /// @param port first port to try
        /// @param autoIncrement try the next ports (up to +100) when `port` is taken
        /// @param connectTimeout limit for opening a connection to another node, handshakes included
        /// @param writeTimeout how long a write to another node may go without progress before its
        ///     connection is closed; the next request opens a new one
        /// @param security TLS and cluster secret the links must use; see [TransportSecurity]
        /// @param maxMessageBytes largest payload, request or response, the transport sends or accepts; a
        ///     peer announcing a larger one is refused before anything is allocated for it. Between
        ///     [#MIN_MESSAGE_BYTES] and [#MAX_MESSAGE_BYTES]
        public Settings {
            Objects.requireNonNull(writeTimeout, "writeTimeout");
            Objects.requireNonNull(security, "security");
            if (maxMessageBytes < MIN_MESSAGE_BYTES || maxMessageBytes > MAX_MESSAGE_BYTES) {
                throw new IllegalArgumentException("maxMessageBytes must be between " + MIN_MESSAGE_BYTES + " and "
                        + MAX_MESSAGE_BYTES + ", not " + maxMessageBytes);
            }
        }

        /// Settings with the default `writeTimeout` and `maxMessageBytes`.
        ///
        /// @param bindAddress local address to listen on (`0.0.0.0` for all)
        /// @param port first port to try
        /// @param autoIncrement try the next ports (up to +100) when `port` is taken
        /// @param connectTimeout limit for opening a connection to another node, handshakes included
        /// @param security TLS and cluster secret the links must use; see [TransportSecurity]
        public Settings(
                String bindAddress,
                int port,
                boolean autoIncrement,
                Duration connectTimeout,
                TransportSecurity security) {
            this(
                    bindAddress,
                    port,
                    autoIncrement,
                    connectTimeout,
                    DEFAULT_WRITE_TIMEOUT,
                    security,
                    DEFAULT_MESSAGE_BYTES);
        }

        /// Settings without security ([TransportSecurity#NONE]).
        ///
        /// @param bindAddress local address to listen on (`0.0.0.0` for all)
        /// @param port first port to try
        /// @param autoIncrement try the next ports (up to +100) when `port` is taken
        /// @param connectTimeout limit for opening a connection to another node, handshakes included
        public Settings(String bindAddress, int port, boolean autoIncrement, Duration connectTimeout) {
            this(bindAddress, port, autoIncrement, connectTimeout, TransportSecurity.NONE);
        }
    }

    /// Opens a transport. A factory that cannot apply `settings.security()` must throw rather than open an
    /// unprotected transport. Members of two versions of Legio may not understand each other: the TCP
    /// transport refuses the other version when a connection opens, and any other transport must do the same.
    ///
    /// @param settings endpoints, timeouts and peer authentication requirements
    /// @return the transport bound to this member
    /// @throws IOException if the underlying I/O operation fails
    Transport open(Settings settings) throws IOException;
}
