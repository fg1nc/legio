package io.fginc.legio.dataset.csv;

import de.siegmar.fastcsv.reader.AbstractBaseCsvCallbackHandler;
import de.siegmar.fastcsv.reader.CloseableIterator;
import de.siegmar.fastcsv.reader.CsvParseException;
import de.siegmar.fastcsv.reader.CsvReader;
import de.siegmar.fastcsv.reader.FieldMismatchStrategy;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * The records of a CSV file, read by FastCSV (RFC 4180), with the rules of {@link CsvSource}: an
 * unquoted empty field is {@code null}, a quoted one ({@code ""}) the empty string, an empty line a
 * record without fields, and a record longer than its limit fails.
 */
final class CsvRecords {

    /** @param line the number of the line the record starts on, from 1 */
    record Fields(long line, List<String> values) {}

    private final CloseableIterator<Fields> records;
    private final int maxRecordChars;

    CsvRecords(BufferedReader in, char delimiter, int maxRecordChars) throws IOException {
        this.maxRecordChars = maxRecordChars;
        in.mark(1);
        if (in.read() != 0xFEFF) {
            in.reset();
        }
        records = CsvReader.builder()
                .fieldSeparator(delimiter)
                .skipEmptyLines(false)
                .extraFieldStrategy(FieldMismatchStrategy.IGNORE)
                .missingFieldStrategy(FieldMismatchStrategy.IGNORE)
                .allowUnclosedQuote(false)
                .maxBufferSize(bufferChars(maxRecordChars))
                .build(new Handler(), in)
                .iterator();
    }

    /**
     * The most FastCSV may buffer for one field: it wants room to read 8,192 characters at once besides
     * the field, and grows its buffer by doubling, so a power of two. The handler checks the exact limit.
     */
    private static int bufferChars(int maxRecordChars) {
        long wanted = maxRecordChars + 16_384L;
        return wanted > 1 << 30 ? Integer.MAX_VALUE - 8 : Integer.highestOneBit((int) wanted - 1) << 1;
    }

    /** The next record, {@code null} at the end; no value for an empty line. */
    Fields next() throws IOException {
        try {
            return records.hasNext() ? records.next() : null;
        } catch (UncheckedIOException e) {
            throw e.getCause();
        } catch (CsvParseException e) {
            throw new IOException(
                    e.getMessage()
                            + (e.getCause() == null ? "" : ": " + e.getCause().getMessage()),
                    e);
        }
    }

    private final class Handler extends AbstractBaseCsvCallbackHandler<Fields> {
        private List<String> values;
        private long chars;

        @Override
        protected void handleBegin(long line) {
            values = new ArrayList<>();
            chars = 0;
        }

        @Override
        protected void handleField(int index, char[] buffer, int offset, int length, boolean quoted) {
            chars += length + 1L;
            if (chars > maxRecordChars) {
                throw new CsvParseException(
                        "A record longer than " + maxRecordChars + " characters at line " + getStartingLineNumber());
            }
            values.add(length == 0 && !quoted ? null : new String(buffer, offset, length));
        }

        @Override
        protected Fields buildRecord() {
            return new Fields(getStartingLineNumber(), values);
        }
    }
}
