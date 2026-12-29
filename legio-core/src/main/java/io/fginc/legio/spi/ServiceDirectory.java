package io.fginc.legio.spi;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;

/// A member's current view of optional services. A discovery result is a routing hint,
/// never a reservation. The receiver checks the target again before invoking the service.
public interface ServiceDirectory {
    /// Stable service name and exact protocol version. Names are local to the cluster.
    /// May be stored in a serializable source or sink alongside its configuration.
    record Capability(String name, int version) implements java.io.Serializable {
        /// A separator outside the service name alphabet prevents nested names sharing a namespace.
        public static final String CONTROL_PREFIX = "__legio.service:";

        public static final String DATA_PREFIX = "__legio.service-data:";

        public String dataPrefix() {
            return DATA_PREFIX + name + "/";
        }

        public String controlPrefix() {
            return CONTROL_PREFIX + name + "/";
        }

        private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9._-]{0,62}");

        /// Rejects names outside the wire alphabet and non-positive versions.
        public Capability {
            if (!NAME.matcher(name).matches() || version <= 0) {
                throw new IllegalArgumentException("Invalid capability " + name + " version " + version);
            }
        }
    }

    /// The process that advertised a service. Restarting invalidates an earlier target.
    record Target(String uuid, long generation, Capability capability) {
        /// Requires a member and a capability.
        public Target {
            Objects.requireNonNull(uuid);
            Objects.requireNonNull(capability);
        }
    }

    /// Returns live candidates in the local view, including this member if eligible.
    List<Target> targets(Capability capability);

    /// Returns targets of the service that also advertise every required contract
    /// (service or connector) in the same process generation. A connector is not an RPC target.
    List<Target> targets(Capability capability, Set<Capability> requirements);

    /// Whether this exact target generation is currently eligible and advertises the requirements.
    /// Like discovery, this is a hint. The receiver checks the target again.
    default boolean eligible(Target target, Set<Capability> requirements) {
        return targets(target.capability(), requirements).contains(target);
    }

    /// Sends one operation with the member's call timeout. No automatic retries.
    /// A [Refused] failure means the service was not invoked. Other failures may have
    /// an unknown outcome, including a lost reply. Payloads are opaque bytes.
    CompletableFuture<byte[]> request(Target target, String operation, byte[] payload);

    /// A definitive refusal before invoking the service.
    final class Refused extends RuntimeException {
        /// Describes why the operation was refused.
        public Refused(String reason) {
            super(reason);
        }
    }
}
