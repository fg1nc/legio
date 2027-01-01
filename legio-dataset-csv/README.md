<!-- Keep in sync with README.fr.md. -->

# legio-dataset-csv

[Français](README.fr.md)

CSV source and destination of Legio datasets (JPMS module `io.fginc.legio.dataset.csv`). Runtime
dependencies: `legio-core`, slf4j and [FastCSV](https://fastcsv.org) (100 KB, no dependency), which reads and writes the format.

Install this connector on the member that submits the job and on the
[Dataset executors](../legio-dataset/README.md#place-a-stage) that read or
write CSV. The Dataset service announces `dataset.csv@1` there.
For a `legio:` URI, also add [`legio-files`](../legio-files/README.md)
and enable `service(LegioFiles.SERVICE)` on these members.

Add [`legio-dataset-client`](../legio-dataset-client/README.md) to
submit from a member without an engine. The connector alone does not install
`legio-dataset`. Install this engine explicitly on the executors.

```java
Dataset<Row> sales = Datasets.on(legio)
        .read(CsvSource.of("legio:/data/sales").type("amount", CsvType.DOUBLE))
        .where(Filter.gt("amount", 100.0));
sales.write(CsvSink.to("/shared/out").overwriting());
```

- **Reading.** One partition per visible `.csv` file of a directory (or a single file). UTF-8,
  RFC 4180 (quotes, line breaks inside a field), BOM ignored. The first line is a header by
  default (`header(false)`, `columns(...)` otherwise). Columns are text unless you call `type(column,
  CsvType.INT | LONG | DOUBLE | DECIMAL | BOOLEAN | DATE)`, also on a generated name (`c0`, `c1`… without
  a header, as many as there are fields in the first record). An empty field is `null`, `""` is the
  empty string. An empty line is skipped, except with a single column: it is then a `null` row,
  as `CsvSink` writes it. Text after a closing quote (`"a"b`) makes the task fail. Any `Filter` is accepted: each row is tested as it is read.
- **Files you do not control.** A record of more than `maxRecordChars` characters (16 Mi by
  default) makes the task fail instead of growing in memory without end; a symbolic link in the
  directory is not read.
- **Writing.** One `part-0000N.csv` file per partition, then `_SUCCESS`. Each partition is written
  to a hidden file that belongs to this write, renamed without replacement: a second attempt does not
  overwrite it. The files take their name at commit, once all the partitions are written:
  a delayed task of a previous write never slips its file into the next one. A
  directory that already contains a write is refused, unless you use `overwriting()`.
- **Replacement.** With `overwriting()`, the previous files stay readable until all the new
  partitions are written: a job that fails or is canceled before that changes nothing. The commit then removes the
  old files, then shows the new ones. During that short time, files are missing and `_SUCCESS` is absent.
- **Export run again.** `sales.write("sales-2026-03-31", CsvSink.to(...))` can be run again with the same id after
  a stop at any point, even between two renames: the missing files are added, and a
  finished export no longer changes. `_SUCCESS` is a text file that names the export shown and the 1,000
  before it: keep it as long as one of them may run again.
  [Exact guarantee](../docs/reference/datasets.md#run-an-export-again-after-a-stop).
- **Location.** A path or URI (`legio:`, `file:`) that designates the same files on the members that access it.
- **Large files.** By default, a single task reads each file. With `multiline(false)`, a file of more than 64 MiB
  is read in several parts, one per partition (`partBytes(...)` changes this size). No field may then contain
  a line break: otherwise the job fails and says so, whatever the size of the file. Until the task that
  finds it has failed, others can return wrong rows: keep a result only once the whole file has been read.

## Export to a spreadsheet

To hand third-party data to a spreadsheet user, explicitly enable
`forSpreadsheet()` on the sink. The ordinary CSV mode keeps texts as they are, even
when they look like formulas. CSV quotes alone delimit a field and do not force
the spreadsheet to treat it as text.

```java
sales.write(CsvSink.to("/shared/export").delimiter(';').forSpreadsheet());
```

The option adds an apostrophe before the headers and the text values that start with
`=`, `+`, `-` or `@`, including their full-width variants, even after spaces. It also handles
the control and format characters at the start of a field (tab, line break, BOM…).
So the string `"-42"` becomes `'-42`, while the number `-42` stays `-42`. The usual Java
numbers (wrapped primitive types, `BigDecimal` and `BigInteger`) keep their representation.

Use this mode for presentation only. The apostrophe is part of the file and `CsvSource` keeps it
when it reads the file back. Two distinct column names can therefore become identical. Use the same
version of the connector on the members that process the CSV, and check the separator and the interpretation of the cells
in the target spreadsheet. Depending on the importer, or after the file is saved again, the protection can be
lost. For untrusted data, import the columns as text with formula calculation
disabled.
