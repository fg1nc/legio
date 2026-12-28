package io.fginc.legio.internal.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.Member;
import io.fginc.legio.Topology;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TopologyAttributeTest {

    private final Member member = new Member("m", "10.0.0.1", 5701, false);

    @Test
    void aTopologyReadsBackFromItsRecord() {
        Topology topology = new Topology("eu-west-1a", "r12", "node-7");
        MemberRecord record = new MemberRecord(
                member, 0, 1, MemberState.ALIVE, Map.of(TopologyAttribute.KEY, TopologyAttribute.encode(topology)));
        assertEquals(Optional.of(topology), TopologyAttribute.of(record));
        assertEquals(Optional.empty(), TopologyAttribute.of(new MemberRecord(member, 0, MemberState.ALIVE)));
    }

    @Test
    void anUnreadableValueCountsAsNoTopology() {
        assertEquals(Optional.empty(), TopologyAttribute.decode("only-one-level"));
        assertEquals(Optional.empty(), TopologyAttribute.decode("\u001F\u001F"));
        assertEquals(Optional.empty(), TopologyAttribute.decode(" z\u001F\u001Fh"));
    }

    @Test
    void theApplicationSeesOnlyItsOwnAttributes() {
        assertEquals(
                Map.of("http.url", "u"),
                TopologyAttribute.visible(Map.of(
                        "http.url", "u", TopologyAttribute.KEY, "z\u001F\u001Fh", MemberRecord.POLICY, "1:FROZEN")));
    }
}
