package io.fginc.legio.dataset.parquet;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** How the pages of a Parquet file are compressed. */
public enum ParquetCodec {
    /** Not compressed. */
    UNCOMPRESSED(0),
    /** Snappy: fast, compresses less (this module's own implementation). */
    SNAPPY(1),
    /** Gzip: slower, compresses more (the JDK's). */
    GZIP(2);

    /** The most bytes deflate gives for one byte it reads. */
    private static final int DEFLATE_RATIO = 1032;

    /** Its number in the footer. */
    final int id;

    ParquetCodec(int id) {
        this.id = id;
    }

    /** The codec numbered {@code id}; {@code null} for one this module does not read (LZO, Brotli, LZ4, Zstd). */
    static ParquetCodec of(int id) {
        for (ParquetCodec codec : values()) {
            if (codec.id == id) {
                return codec;
            }
        }
        return null;
    }

    byte[] compress(byte[] data) {
        return switch (this) {
            case UNCOMPRESSED -> data;
            case SNAPPY -> Snappy.compress(data);
            case GZIP -> {
                ByteArrayOutputStream buffer = new ByteArrayOutputStream(data.length / 2 + 32);
                try (GZIPOutputStream out = new GZIPOutputStream(buffer)) {
                    out.write(data);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                yield buffer.toByteArray();
            }
        };
    }

    /**
     * The {@code size} bytes {@code data} decompresses to. {@code size} comes from the file: it is
     * checked against what {@code data} can give before anything is allocated, and the output may
     * not run past it.
     *
     * @throws ParquetFormatException when {@code data} is malformed or does not give {@code size} bytes
     */
    byte[] decompress(byte[] data, int size) throws IOException {
        if (size < 0 || size > ParquetLimits.MAX_ARRAY) {
            throw new ParquetFormatException("A page of " + size + " bytes");
        }
        byte[] out = switch (this) {
            case UNCOMPRESSED -> data;
            case SNAPPY -> Snappy.decompress(data, size);
            case GZIP -> {
                if (size > (long) data.length * DEFLATE_RATIO + 1024) {
                    throw new ParquetFormatException(
                            "A page of " + size + " bytes from " + data.length + " gzip bytes");
                }
                try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(data))) {
                    // Read in steps: the allocation follows what the stream gives, one byte past size at most.
                    yield in.readNBytes(size + 1);
                } catch (IOException e) {
                    throw new ParquetFormatException("Bad gzip page: " + e.getMessage(), e);
                }
            }
        };
        if (out.length != size) {
            throw new ParquetFormatException(
                    "Page of " + out.length + " bytes once decompressed, " + size + " declared");
        }
        return out;
    }
}
