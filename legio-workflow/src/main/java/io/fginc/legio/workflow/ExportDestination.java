package io.fginc.legio.workflow;

import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory.Capability;

/// Where the export steps of a workflow write. Every member has it on its classpath, and the workflow only
/// knows its name: the address and the password stay on the members, out of what the workflow keeps on disk.
///
/// ```java
/// public final class Reporting implements ExportDestination {
///     public String name() {
///         return "reporting";
///     }
///
///     public DataSink<Row> open(String table) {
///         String url = System.getenv("REPORTING_URL");
///         return JdbcSink.into(JdbcConnector.url(url, "legio", "REPORTING_PASSWORD"), table);
///     }
/// }
/// ```
///
/// Name the class in `META-INF/services/io.fginc.legio.spi.Connector`, or in a `provides` clause for a module.
/// It needs a public constructor without parameters, which opens nothing.
///
/// The frozen code of a workflow does not contain this class. A workflow in progress therefore uses the
/// destination its members have when it exports.
public interface ExportDestination extends Connector {
    /// {@return the name the export steps give, unique among the destinations of a member: 1 to 40 lower case
    /// letters, digits, `.`, `_` or `-`}
    String name();

    /// Gives what writes to `target`. Called several times for one export, on several members, even when nothing
    /// is left to write: open the connections in the methods of the sink, with a time limit.
    ///
    /// @param target what the step gives, such as a table or a directory. Refuse the ones you do not expect with
    ///     an [IllegalArgumentException]
    /// @return a sink that is [repeatable][DataSink#repeatable()], as those of `legio-dataset-jdbc`,
    ///     `legio-dataset-csv` and `legio-dataset-parquet` are
    /// @throws Exception if the member cannot write there. The export is tried again later
    DataSink<? super Row> open(String target) throws Exception;

    /// Says what a failure of this destination means, on the member where it happened. By default the status of
    /// the workflow only shows the classes of the exceptions, because their messages can hold an address or a
    /// password. Log the failure here if you want its details.
    ///
    /// @param failure what [#open] or the sink threw
    /// @return a text without any secret, kept on disk with the workflow, or null
    default String describe(Throwable failure) {
        return null;
    }

    /// Keep the default.
    @Override
    default Capability service() {
        return Workflows.COORDINATION;
    }

    /// Keep the default.
    @Override
    default Capability capability() {
        return Destinations.capability(name());
    }
}
