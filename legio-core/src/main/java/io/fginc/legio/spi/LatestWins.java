package io.fginc.legio.spi;

/** {@link ConflictResolver#latestWins()}: one instance, recognized by identity. */
final class LatestWins implements ConflictResolver<Object, Object> {
    static final LatestWins INSTANCE = new LatestWins();

    private LatestWins() {}

    @Override
    public Object resolve(Object key, Version<Object> older, Version<Object> newer) {
        return newer.value();
    }

    @Override
    public String toString() {
        return "latestWins";
    }
}
