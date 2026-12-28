import io.fginc.legio.api.Observation;
import io.fginc.legio.operations.MapLines;
import io.fginc.legio.operations.ServiceLines;
import io.fginc.legio.operations.ComputeLines;
import java.util.List;

final class RenderSmoke {
    public static void main(String[] args) {
        if (!"io.fginc.legio.operations".equals(ServiceLines.class.getModule().getName())
                || !"\"ok\"".equals(ServiceLines.quote("ok"))
                || !"[]".equals(ComputeLines.join(List.of(), true))
                || !"{\"complete\":true,\"maps\":[]}".equals(MapLines.maps(new Observation.Catalog(true, List.of()), true))) {
            throw new AssertionError("Unexpected rendering on the module path");
        }
    }
}
