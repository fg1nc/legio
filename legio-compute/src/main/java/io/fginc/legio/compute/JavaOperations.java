package io.fginc.legio.compute;

import io.fginc.legio.*;

/// Java client operations do not advertise a task executor.
public final class JavaOperations implements MemberContext.Operations, io.fginc.legio.spi.DeploymentTrust {
    @Override
    public Applications applications(LegioNode member) {
        return new Deployments(MemberContext.of(member));
    }

    @Override
    public io.fginc.legio.api.Compute compute(LegioNode member) {
        return new MemberCompute(member);
    }

    @Override
    public Class<? extends ClassLoader> loaderType() {
        return Deployments.loaderType();
    }
}
