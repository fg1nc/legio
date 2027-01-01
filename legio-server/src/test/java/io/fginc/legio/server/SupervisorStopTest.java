package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** How the supervisor ends its server, where the system can ask a process to stop and where it cannot. */
class SupervisorStopTest {

    @Test
    void aServerThatCanBeAskedToStopIsAskedAtOnce() throws Exception {
        assertEquals(List.of("destroy", "wait"), stop(true, false));
    }

    /** As on Windows, where the server received the Ctrl-C of the console itself. */
    @Test
    void aServerThatCanOnlyBeKilledEndsByItself() throws Exception {
        assertEquals(List.of("wait at most 60 s"), stop(false, true));
    }

    @Test
    void aServerThatDoesNotEndByItselfIsKilled() throws Exception {
        assertEquals(List.of("wait at most 60 s", "destroy", "wait"), stop(false, false));
    }

    /** What is asked of the server, in order. */
    private static List<String> stop(boolean normalTermination, boolean endsByItself) throws InterruptedException {
        var calls = new ArrayList<String>();
        ServerSupervisor.stop(new Process() {
            @Override
            public boolean supportsNormalTermination() {
                return normalTermination;
            }

            @Override
            public void destroy() {
                calls.add("destroy");
            }

            @Override
            public int waitFor() {
                calls.add("wait");
                return 0;
            }

            @Override
            public boolean waitFor(long timeout, TimeUnit unit) {
                calls.add("wait at most " + unit.toSeconds(timeout) + " s");
                return endsByItself;
            }

            @Override
            public int exitValue() {
                throw new UnsupportedOperationException();
            }

            @Override
            public OutputStream getOutputStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream getInputStream() {
                throw new UnsupportedOperationException();
            }

            @Override
            public InputStream getErrorStream() {
                throw new UnsupportedOperationException();
            }
        });
        return calls;
    }
}
