module io.fginc.legio.raft {
    requires io.fginc.legio;

    provides io.fginc.legio.engine.Consensus.Provider with
            io.fginc.legio.raft.RaftProvider;
}
