package smoke;

import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;

public final class Consumer {
    public static void main(String[] args) throws Exception {
        try (Legio client = Nuntius.connect(java.util.List.of(URI.create(args[0])), System.getenv("CLIENT_TOKEN"))) {
            Business.exercise(client);
        }
        System.out.println("Consumer OK on " + Runtime.version() + ", module " + Consumer.class.getModule());
    }
}
