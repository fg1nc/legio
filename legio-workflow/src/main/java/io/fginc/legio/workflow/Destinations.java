package io.fginc.legio.workflow;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.workflow.internal.WorkflowProvider;
import java.util.ServiceLoader;
import java.util.regex.Pattern;

/// The destinations of this member.
final class Destinations {
    private static final Pattern NAME = Pattern.compile("[a-z0-9][a-z0-9._-]{0,39}");

    private Destinations() {}

    static boolean valid(String name) {
        return NAME.matcher(name).matches();
    }

    /// What a member that has this destination advertises.
    static Capability capability(String name) {
        if (!valid(name)) {
            throw new IllegalArgumentException(
                    "Invalid destination name '" + name + "': use 1 to 40 lower case letters, digits, '.', '_' or '-'");
        }
        return new Capability(WorkflowProvider.SERVICE.name() + ".export." + name, 1);
    }

    /// {@return the destination of this name, or null}
    static ExportDestination find(String name) {
        // As the members look for connectors when they start.
        for (var connector : ServiceLoader.load(Connector.class, MemberService.class.getClassLoader())) {
            if (connector instanceof ExportDestination destination
                    && destination.service().equals(WorkflowProvider.SERVICE)
                    && destination.name().equals(name)) return destination;
        }
        return null;
    }

    static ExportDestination required(String name) {
        var destination = find(name);
        if (destination == null) throw new LegioException("This member has no destination '" + name + "'");
        return destination;
    }
}
