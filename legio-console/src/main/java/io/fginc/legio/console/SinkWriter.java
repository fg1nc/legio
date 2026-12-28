package io.fginc.legio.console;

import java.io.Writer;

/**
 * A {@link Writer} that hands complete lines to a {@link LineSink}: picocli's help and error
 * messages then go through the same path as command results, above the prompt on a terminal. A
 * partial line is written on {@link #flush()}.
 */
final class SinkWriter extends Writer {

    private final LineSink sink;
    private final StringBuilder pending = new StringBuilder();

    SinkWriter(LineSink sink) {
        this.sink = sink;
    }

    @Override
    public synchronized void write(char[] chars, int offset, int length) {
        for (int i = offset; i < offset + length; i++) {
            char c = chars[i];
            if (c == '\n') {
                emit();
            } else if (c != '\r') {
                pending.append(c);
            }
        }
    }

    @Override
    public synchronized void flush() {
        if (!pending.isEmpty()) {
            emit();
        }
    }

    @Override
    public void close() {
        flush();
    }

    private void emit() {
        String line = pending.toString();
        pending.setLength(0);
        sink.println(line);
    }
}
