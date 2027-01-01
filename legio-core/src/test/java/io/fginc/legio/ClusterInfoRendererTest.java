package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ClusterInfoRendererTest {
    private static class Custom implements ClusterInfo.Renderer {
        @Override
        public String cluster(ClusterInfo snapshot) {
            throw new AssertionError();
        }

        @Override
        public String banner(
                String cluster, Member self, String version, Optional<Instant> built, Optional<Boolean> color) {
            throw new AssertionError();
        }
    }

    @Test
    void highestPriorityWinsInEitherDiscoveryOrder() {
        var fallback = new Custom() {
            @Override
            public int priority() {
                return -1;
            }
        };
        var custom = new Custom();
        assertEquals(0, custom.priority());
        assertSame(custom, ClusterInfo.selectRenderer(List.of(fallback, custom)).orElseThrow());
        assertSame(custom, ClusterInfo.selectRenderer(List.of(custom, fallback)).orElseThrow());
    }

    @Test
    void tiesKeepFirstProviderAndRenderingRemainsOptional() {
        var first = new Custom();
        assertSame(
                first, ClusterInfo.selectRenderer(List.of(first, new Custom())).orElseThrow());
        assertTrue(ClusterInfo.selectRenderer(List.of()).isEmpty());
    }
}
