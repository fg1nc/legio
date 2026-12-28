module io.fginc.legio.cp {
    requires io.fginc.legio;

    provides io.fginc.legio.MemberConsensus with
            io.fginc.legio.cp.ConsensusProvider;
}
