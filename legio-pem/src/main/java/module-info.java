/** Optional PEM identities and trust bundles for TLS. */
module io.fginc.legio.pem {
    requires io.fginc.legio;

    provides io.fginc.legio.spi.PemProvider with
            io.fginc.legio.pem.PemStores;
}
