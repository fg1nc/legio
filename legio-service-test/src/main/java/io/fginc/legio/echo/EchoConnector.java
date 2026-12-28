package io.fginc.legio.echo;

import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory.Capability;

/// A passive capability advertised with echo. The caller does not need this class.
public final class EchoConnector implements Connector {
    @Override
    public Capability service() {
        return Echo.ECHO;
    }

    @Override
    public Capability capability() {
        return new Capability("test.echo.reader", 2);
    }
}
