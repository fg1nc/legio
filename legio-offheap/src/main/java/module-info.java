/**
 * Off-heap storage for Legio: {@link io.fginc.legio.offheap.OffHeapPartitionStore} keeps the entries of
 * the maps in native memory, through the Foreign Function &amp; Memory API.
 * The core finds its {@link io.fginc.legio.offheap.OffHeapStores provider} by itself.
 */
module io.fginc.legio.offheap {
    requires transitive io.fginc.legio;

    exports io.fginc.legio.offheap;

    provides io.fginc.legio.spi.OffHeapStoreProvider with
            io.fginc.legio.offheap.OffHeapStores;
}
