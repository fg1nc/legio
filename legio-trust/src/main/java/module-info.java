/** Optional trust provider loaded by the member. */
module io.fginc.legio.trust {
    requires io.fginc.legio;

    provides io.fginc.legio.spi.PeerDirectoryProvider with
            io.fginc.legio.trust.ManagedTrust;
}
