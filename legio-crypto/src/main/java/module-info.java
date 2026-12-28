/** Optional crypto provider loaded by the member. */
module io.fginc.legio.crypto {
    requires io.fginc.legio;

    provides io.fginc.legio.spi.KeyProvider.Sources with
            io.fginc.legio.crypto.KeySources;
    provides io.fginc.legio.spi.ValueCipherProvider with
            io.fginc.legio.crypto.AesGcmProvider;
}
