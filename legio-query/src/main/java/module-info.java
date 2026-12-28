module io.fginc.legio.query {
    requires transitive io.fginc.legio;

    exports io.fginc.legio.query;

    provides io.fginc.legio.MapQueries with
            io.fginc.legio.query.JavaQueryProvider;
}
