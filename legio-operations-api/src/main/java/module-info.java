/// Portable operational views and their wire contracts for embedded and HTTP clients.
module io.fginc.legio.operations {
    requires transitive io.fginc.legio.api;

    exports io.fginc.legio.operations;

    uses io.fginc.legio.operations.ComputeLines.Renderer;
    uses io.fginc.legio.operations.MapLines.Renderer;
    uses io.fginc.legio.operations.ServiceLines.Renderer;
}
