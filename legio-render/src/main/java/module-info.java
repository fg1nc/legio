/** Text and JSON views shared by Legio launchers. */
module io.fginc.legio.render {
    requires io.fginc.legio.operations;

    provides io.fginc.legio.operations.ServiceLines.Renderer with
            io.fginc.legio.render.ServiceRenderer;
    provides io.fginc.legio.operations.MapLines.Renderer with
            io.fginc.legio.render.MapRenderer;
    provides io.fginc.legio.operations.ComputeLines.Renderer with
            io.fginc.legio.render.ComputeRenderer;
}
