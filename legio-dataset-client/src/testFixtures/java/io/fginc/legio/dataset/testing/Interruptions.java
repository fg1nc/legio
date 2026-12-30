package io.fginc.legio.dataset.testing;

import java.util.function.Function;

/**
 * Stops a sink between two effects on its destination, for {@link DataSinkContract}. An effect is
 * what another program sees, now or after a crash: a file created, renamed or deleted, a transaction
 * committed. The destination under test goes through a layer that calls {@link #access} before each
 * operation and {@link #effect} after each effect: {@link InterruptedFiles} for files, a proxy of the
 * connection for a database.
 *
 * <p>Nothing happens until {@link #stopAfter} or {@link #loseAnswerOf} chooses an effect, counted
 * from 1. Safe for use by several threads.
 */
public final class Interruptions {

    /** The process stopped: an {@link Error}, so that no handler of the sink runs as if it were alive. */
    public static final class Stopped extends Error {
        private static final long serialVersionUID = 1L;

        Stopped() {
            super("stopped by the test");
        }
    }

    private int effects;
    private int chosen;
    private boolean stop;
    private boolean stopped;
    private boolean reached;

    /// With nothing to interrupt until told.
    public Interruptions() {}

    /// Stops the process just after effect `effect`: every access then fails with [Stopped] until [#none].
    ///
    /// @param effect number of the effect, from 1, counted from now
    public synchronized void stopAfter(int effect) {
        choose(effect, true);
    }

    /// Lets effect `effect` happen but fails the call that made it, once: the answer is lost.
    ///
    /// @param effect number of the effect, from 1, counted from now
    public synchronized void loseAnswerOf(int effect) {
        choose(effect, false);
    }

    /// Interrupts nothing any more; the process, if stopped, starts again.
    public synchronized void none() {
        choose(0, false);
    }

    /// {@return whether the chosen effect took place}
    public synchronized boolean reached() {
        return reached;
    }

    private void choose(int effect, boolean stop) {
        effects = 0;
        chosen = effect;
        this.stop = stop;
        stopped = false;
        reached = false;
    }

    /// To call before each operation on the destination.
    ///
    /// @throws Stopped when the process is stopped
    public synchronized void access() {
        if (stopped) {
            throw new Stopped();
        }
    }

    /// To call after each effect on the destination.
    ///
    /// @param <E> how the destination reports a failure
    /// @param failure makes the exception of a lost answer from its message
    /// @throws Stopped when the process stops after this effect
    /// @throws E when the answer of this effect is lost
    public synchronized <E extends Exception> void effect(Function<String, E> failure) throws E {
        access();
        if (++effects != chosen) {
            return;
        }
        reached = true;
        if (stop) {
            stopped = true;
            throw new Stopped();
        }
        throw failure.apply("answer lost by the test");
    }
}
