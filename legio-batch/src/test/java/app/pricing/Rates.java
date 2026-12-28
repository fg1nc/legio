package app.pricing;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/// A dependency of the function, with a resource.
public final class Rates {
    private Rates() {}

    public static long percent() throws IOException {
        try (var in = Rates.class.getResourceAsStream("/app/pricing/rate.txt")) {
            return Long.parseLong(new String(in.readAllBytes(), StandardCharsets.UTF_8).trim());
        }
    }
}
