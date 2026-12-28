/**
 * Legio: distributed key-value store and compute grid for the JVM.
 * Exports the API ({@code io.fginc.legio}) and the extension points ({@code io.fginc.legio.spi}).
 * {@code io.fginc.legio.internal.*} can change at any release.
 */
module io.fginc.legio {
    requires transitive io.fginc.legio.api;

    exports io.fginc.legio;
    exports io.fginc.legio.spi;
    exports io.fginc.legio.engine;

    // The store of the maps kept off-heap: legio-offheap, when present.
    uses io.fginc.legio.spi.OffHeapStoreProvider;
    uses io.fginc.legio.spi.MemberService;
    uses io.fginc.legio.LegioConfig.ServiceEnvironment;
    uses io.fginc.legio.spi.Connector;
    uses io.fginc.legio.spi.NearCacheProvider;
    uses io.fginc.legio.spi.PersistenceProvider;
    uses io.fginc.legio.spi.ValueCipherProvider;
    uses io.fginc.legio.spi.KeyProvider.Sources;
    uses io.fginc.legio.spi.PeerDirectoryProvider;
    uses io.fginc.legio.spi.PemProvider;
    uses io.fginc.legio.JvmInfo.Sampler;
    uses io.fginc.legio.ClusterInfo.Renderer;
    uses io.fginc.legio.spi.ValueRenderer;
    uses io.fginc.legio.MemberContext.Operations;
    uses io.fginc.legio.spi.DeploymentTrust;
    uses io.fginc.legio.MemberStructures;
    uses io.fginc.legio.MapQueries;
    uses io.fginc.legio.MemberConsensus;
    uses io.fginc.legio.engine.Consensus.Provider;
    uses io.fginc.legio.engine.MapArchive;
    uses io.fginc.legio.spi.EntryCommand.Provider;
}
