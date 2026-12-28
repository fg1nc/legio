package io.fginc.legio.dataset.parquet;

import java.io.Serializable;

/**
 * How much a {@link ParquetFile} decodes at most, so that a hostile or broken file fails with a
 * {@link ParquetFormatException} instead of exhausting the heap of the member that reads it.
 *
 * <pre>{@code
 * ParquetSource source = ParquetSource.of("/data/wide")
 *         .limits(new ParquetLimits(5_000_000L, 256 << 20));
 * }</pre>
 *
 * <p>A file is decoded a page at a time, a page of each column read. {@code maxValues} bounds the values
 * a reader holds decoded at once, every column together: the page of each column and its dictionary.
 * A file of many columns whose pages are each small enough still cannot fill the heap. The sizes a
 * file declares are checked before anything is allocated: a page that would take the values held past
 * {@code maxValues} (rows, nulls included), a page larger than {@code maxPageBytes} once decompressed,
 * or larger than its compressed bytes can possibly give, is refused.
 *
 * <p>{@link #AUTOMATIC} (0) sizes a limit on the heap of the member that reads: at most
 * {@code maxMemory / 256} values held (a decoded value takes some 40 bytes) and pages of at most
 * {@code maxMemory / 8} bytes and 256 MiB.
 *
 * @param maxValues    the most values held decoded at once, all columns together, or {@link #AUTOMATIC}
 * @param maxPageBytes the most bytes of a page once decompressed, or {@link #AUTOMATIC}
 */
public record ParquetLimits(long maxValues, int maxPageBytes) implements Serializable {

    /** A limit sized on the heap of the member that reads. */
    public static final int AUTOMATIC = 0;

    /** Both limits {@link #AUTOMATIC}. */
    public static final ParquetLimits DEFAULT = new ParquetLimits(AUTOMATIC, AUTOMATIC);

    /** The largest array the JVM allocates. */
    static final int MAX_ARRAY = Integer.MAX_VALUE - 16;

    private static final int MAX_AUTOMATIC_PAGE = 256 << 20;

    /// Bounds the values held decoded at once, all columns together, and the decoded bytes of each page.
    /// Zero selects heap-based sizing for that limit.
    ///
    /// @param maxValues the most values held decoded at once, all columns together, or [#AUTOMATIC]
    /// @param maxPageBytes the most bytes of a page once decompressed, or [#AUTOMATIC]
    public ParquetLimits {
        if (maxValues < 0 || maxPageBytes < 0) {
            throw new IllegalArgumentException("Parquet limits are positive, or 0 for automatic");
        }
        if (maxPageBytes > MAX_ARRAY) {
            throw new IllegalArgumentException("Pages of at most " + MAX_ARRAY + " bytes");
        }
    }

    /**
     * The former name of {@link #maxValues()}, kept for binary compatibility with Legio 1.0.
     *
     * @return {@link #maxValues()}
     * @deprecated use {@link #maxValues()}, which now bounds every column together
     */
    @Deprecated(since = "1.1.0", forRemoval = true)
    public long maxPageValues() {
        return maxValues;
    }

    /** The most values held decoded at once on this member, all columns together. */
    long heldValues() {
        return maxValues != AUTOMATIC
                ? maxValues
                : Math.max(1, Runtime.getRuntime().maxMemory() / 256);
    }

    /** The most bytes of a decompressed page on this member. */
    int pageBytes() {
        return maxPageBytes != AUTOMATIC
                ? maxPageBytes
                : (int) Math.max(
                        1, Math.min(MAX_AUTOMATIC_PAGE, Runtime.getRuntime().maxMemory() / 8));
    }
}
