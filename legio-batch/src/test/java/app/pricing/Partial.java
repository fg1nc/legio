package app.pricing;

import io.fginc.legio.batch.DurableBatch;

/// One index in five throws, the next one computes null, the others a value of the application.
public record Partial(boolean always) implements DurableBatch.Function<Position> {
    @Override
    public Position apply(long index, DurableBatch.Sources sources) {
        if (always || index % 5 == 0) throw new IllegalArgumentException("No price for " + index);
        return index % 5 == 1 ? null : new Position("book", index);
    }

    /// Counts the entries of a published output, its null values, and adds up the amounts.
    public record Summary(String map) implements DurableBatch.Function<String> {
        @Override
        public String apply(long index, DurableBatch.Sources sources) {
            var positions = sources.<Long, Position>map(map);
            long[] seen = new long[3];
            positions.forEach((key, position) -> {
                if (key % 5 == 0) throw new IllegalStateException("Failed index " + key);
                seen[0]++;
                if (position == null) seen[1]++;
                else seen[2] += position.amount();
            });
            var seventh = positions.get(7L);
            return positions.size() + " " + seen[0] + " " + seen[1] + " " + seen[2] + " "
                    + (seventh == null ? null : seventh.amount());
        }
    }
}
