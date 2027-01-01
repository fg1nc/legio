<!-- Keep in sync with README.fr.md. -->

# legio-dataset-parquet

[Français](README.fr.md)

Parquet source and destination of Legio datasets (JPMS module `io.fginc.legio.dataset.parquet`), with
our own reader and writer: no Parquet, Thrift, Hadoop or Snappy library.
Runtime dependencies: `legio-core` and slf4j.

Install this connector on the member that submits the job and on the
[Dataset executors](../legio-dataset/README.md#place-a-stage) that read or
write Parquet. The Dataset service announces `dataset.parquet@1` there.
For a `legio:` URI, also add [`legio-files`](../legio-files/README.md)
and enable `service(LegioFiles.SERVICE)` on these members.

Add [`legio-dataset-client`](../legio-dataset-client/README.md) to
submit from a member without an engine. The connector alone does not install
`legio-dataset`. Install this engine explicitly on the executors.

```java
ParquetSchema schema = ParquetSchema.of(
        ParquetSchema.required("id", ParquetType.INT64),
        ParquetSchema.optional("city", ParquetType.STRING),
        ParquetSchema.required("sold", ParquetType.DATE),
        ParquetSchema.optionalDecimal("amount", 18, 2));
sales.write(ParquetSink.to("legio:/data/sales", schema).codec(ParquetCodec.GZIP));

long n = Datasets.on(legio)
        .read(ParquetSource.of("legio:/data/sales"))
        .where(Filter.ge("id", 18_000L))        // row groups excluded by their min/max
        .count();
```

- **Format.** Flat columns `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY` (UTF-8 text
  or binary), required or nullable. Data pages v1 and v2 for reading (v1 for writing),
  encodings `PLAIN`, dictionary (`PLAIN_DICTIONARY`, `RLE_DICTIONARY`) and `RLE` (booleans), definition
  levels in RLE/bit-packing. Codecs: none, Snappy (our own implementation), gzip (JDK). Footer
  in compact Thrift (our own implementation).
- **Dates and decimals, reading.** A `DATE` column gives `LocalDate` values. A `DECIMAL` column (`INT32`, `INT64`,
  `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY`, 1,000 digits at most) gives `BigDecimal` values at the scale of the column. The
  filters compare these values: `Filter.lt("sold", LocalDate.of(2026, 1, 1))`. `ParquetSchema.Column` gives
  `precision` and `scale`. The statistics exclude row groups, except those of decimals stored as bytes: some
  writers order them wrongly or truncate them.
- **Dates and decimals, writing.** `ParquetSchema.optionalDecimal("amount", 18, 2)` declares a `DECIMAL(18, 2)`, of
  1,000 digits at most. It is written as `INT32` up to 9 digits, as `INT64` up to 18, then as
  `FIXED_LEN_BYTE_ARRAY` of the smallest possible size. A column accepts a `BigDecimal`, a `BigInteger` or a
  Java integer, a date a `LocalDate`. **Nothing is rounded**: a value that has too many digits, or nonzero
  decimals beyond the scale, makes the write fail with the name of the column, as does a date outside the range of the
  format (years −5,877,641 to 5,881,580). To round, call `setScale` before you write. Copying a file with its
  own schema keeps types and values; only the physical type of a decimal can change.
- **Writing.** `ParquetWriter` groups the rows into row groups (50,000 by default, `rowGroupRows`)
  and pages of 10,000 rows; a column with repeated values switches to a dictionary. Each column
  carries its statistics (min, max, number of `null`). `ParquetSink` writes one
  `part-0000N.parquet` file per partition, only once (a hidden file that belongs to this write, renamed without
  replacement), which takes its name at commit, then `_SUCCESS`: a delayed task of a
  previous write never slips its file into the next one. With `overwriting()`, the previous files
  stay until all the new ones are written, as in [CSV](../legio-dataset-csv/README.md).
- **Export run again.** `sales.write("sales-2026-03-31", ParquetSink.to(...))` can be run again with the same id after
  a stop at any point, as in [CSV](../legio-dataset-csv/README.md).
  [Exact guarantee](../docs/reference/datasets.md#run-an-export-again-after-a-stop).
- **Reading.** `ParquetSource`: one partition per file, or per row group with `byRowGroup()`.
  Any `Filter` is accepted: the row groups that the statistics exclude are not read, the
  rows of the others are tested. `Filter.isNull` and `isNotNull` use the number of `null`. A text bound
  cut in the middle of a character is ignored. For floating-point columns, the bounds can omit
  the `NaN` values. The reader therefore keeps the group if a `NaN` can satisfy the filter.
  If a bound is itself `NaN`, the reader ignores the bounds of this column for the
  group concerned. This can require reading more pages, in order to keep the valid rows.
  `columns("id", "amount")` keeps only these columns, in this
  order: the others are not read from the file, except those that a filter reads (decoded for the
  test, then removed). An empty list returns empty rows, counted in the smallest column. The rows are decoded page by page, as they are read: each
  column read holds one decoded page and its dictionary, whatever the size of the row group.
  `ParquetFile` reads a file outside a dataset (`mightMatch`, `rows(filter)`,
  `rows(columns, filter)`, `rows(rowGroup, columns, filter)`).
- **Files you do not control.** Each size or number read from the file is checked before
  the allocation: against the size of the file, against what the compressed bytes can give
  (Snappy 64 bytes for 3, deflate 1032 for 1), and against `ParquetLimits` (decoded values held
  at the same time, `null` included, all columns together: the page and the dictionary of each column;
  bytes of a decompressed page). Two columns cannot share the same bytes of the file.
  By default (`ParquetLimits.DEFAULT`), the caps follow the heap of the member that reads:
  `maxMemory / 256` values, `maxMemory / 8` bytes per page (256 MiB at most). The Thrift footer is read
  to a depth of 64 nesting levels at most. A file that is
  malformed, announces more than it contains, or goes beyond the caps, fails with a
  `ParquetFormatException`: its task and the job fail, the member continues. For large pages or many
  columns: `ParquetSource.of(...).limits(new ParquetLimits(values, bytes))`.
- **Nested columns.** A list, a map, a struct or a repeated column is absent from the schema and from the rows,
  and the other columns are read. `ParquetFile.unreadColumns()` names them. Asking for one, in `columns(...)` or
  in a filter, fails. A file that has only such columns is refused.
- **Limits.** No delta
  encodings, LZ4, Zstd, Brotli or LZO codecs, encryption, page indexes or Bloom filters. The logical
  annotations other than text, dates and decimals (times, timestamps) are ignored: the column is read in
  its physical type. An `INT96` column, or a `FIXED_LEN_BYTE_ARRAY` column other than a decimal, is read as `byte[]`. In particular, `UINT_32` and `UINT_64` are read and filtered as
  signed `Integer` and `Long` values. So `4294967295` in `UINT_32` gives `-1`. When the unsigned
  bounds of a group cross the sign bit, the reader tests the rows of this group
  without using these bounds to exclude it. `ParquetFile.annotation(column)` gives the ignored type. The decoded values are objects (`Long`, `Double`…), not arrays of
  primitives.
