/// Non-published provider for testing service discovery outside the core.
module io.fginc.legio.echo {
    requires io.fginc.legio;

    provides io.fginc.legio.spi.Connector with
            io.fginc.legio.echo.EchoConnector;
    provides io.fginc.legio.spi.MemberService with
            io.fginc.legio.echo.Echo;
}
