/** Journal, snapshot and disk block formats for members that persist data. */
module io.fginc.legio.persistence {
    requires io.fginc.legio;

    provides io.fginc.legio.spi.PersistenceProvider with
            io.fginc.legio.persistence.LocalPersistence;
}
