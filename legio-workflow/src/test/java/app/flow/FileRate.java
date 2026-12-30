package app.flow;

import java.io.IOException;
import java.io.UncheckedIOException;

/// Reads its value in the resources of the frozen code.
public final class FileRate implements Rate {
    @Override
    public double value() {
        try (var in = FileRate.class.getResourceAsStream("/rate.txt")) {
            return Double.parseDouble(new String(in.readAllBytes()));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
