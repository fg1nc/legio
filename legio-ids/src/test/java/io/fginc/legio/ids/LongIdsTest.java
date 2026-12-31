package io.fginc.legio.ids;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.UnknownOutcomeException;
import java.util.Objects;
import org.junit.jupiter.api.Test;

class LongIdsTest {
    private final Allocation state = new Allocation();

    @Test
    void reservesOnceAndNeverReusesAnAbandonedBlock() {
        var first = new LongIds(state);
        assertEquals(1, first.nextLong());
        var second = new LongIds(state);
        assertEquals(LongIds.BLOCK_SIZE + 1, second.nextLong());
        for (int id = 2; id <= LongIds.BLOCK_SIZE; id++) assertEquals(id, first.nextLong());
        assertEquals(2, state.requests);
        assertEquals(2L * LongIds.BLOCK_SIZE + 1, first.nextLong());
        assertEquals(3L * LongIds.BLOCK_SIZE + 1, new LongIds(state).nextLong());
    }

    @Test
    void neverInfersOwnershipFromTheValueOfAnUnconfirmedWrite() {
        var generator = new LongIds(state);
        state.loseReply = true;
        assertThrows(UnknownOutcomeException.class, generator::nextLong);
        assertEquals(1, state.requests);
        state.loseReply = false;
        assertEquals(LongIds.BLOCK_SIZE + 1, generator.nextLong());
        assertEquals(2, state.requests);
    }

    @Test
    void lastShortBlockStopsAtTheSignedLimitWithoutWrapping() {
        state.value = Long.MAX_VALUE - 2;
        var generator = new LongIds(state);
        assertEquals(Long.MAX_VALUE - 1, generator.nextLong());
        assertEquals(Long.MAX_VALUE, state.value);
        assertEquals(Long.MAX_VALUE, generator.nextLong());
        assertThrows(IllegalStateException.class, generator::nextLong);
        assertThrows(IllegalStateException.class, new LongIds(state)::nextLong);
        assertEquals(1, state.requests);
    }

    @Test
    void rejectsNegativeZeroAndLocallyObservableRollbacks() {
        var generator = new LongIds(state);
        for (int i = 0; i < LongIds.BLOCK_SIZE; i++) generator.nextLong();
        state.value = null;
        assertThrows(IllegalStateException.class, generator::nextLong);
        state.value = 42L;
        assertThrows(IllegalStateException.class, generator::nextLong);
        state.value = -1L;
        assertThrows(IllegalStateException.class, new LongIds(state)::nextLong);
        state.value = 0L;
        assertThrows(IllegalStateException.class, new LongIds(state)::nextLong);
        assertEquals(1, state.requests);
    }

    @Test
    void givesUpUnderSustainedContentionAndCanThenReserveAFreshBlock() {
        state.loseRace = true;
        var generator = new LongIds(state);
        assertThrows(LegioException.class, generator::nextLong);
        long alreadyReserved = state.value;
        state.loseRace = false;
        assertEquals(alreadyReserved + 1, generator.nextLong());
    }

    private static final class Allocation implements LegioReference<Long> {
        private Long value;
        private int requests;
        private boolean loseReply;
        private boolean loseRace;

        @Override
        public Long get() {
            return value;
        }

        @Override
        public void set(Long value) {
            throw new AssertionError();
        }

        @Override
        public Long getAndSet(Long value) {
            throw new AssertionError();
        }

        @Override
        public boolean compareAndSet(Long expected, Long update) {
            requests++;
            if (!Objects.equals(expected, value)) return false;
            value = update;
            if (loseReply) throw new UnknownOutcomeException("Lost reply", null);
            // A competitor may have won the same block.
            return !loseRace;
        }
    }
}
