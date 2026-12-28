/** Optional nearcache provider loaded by the member. */
module io.fginc.legio.nearcache {
    requires io.fginc.legio;

    provides io.fginc.legio.spi.NearCacheProvider with
            io.fginc.legio.nearcache.LocalCaches;
}
