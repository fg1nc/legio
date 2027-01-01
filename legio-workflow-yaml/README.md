<!-- Keep in sync with README.fr.md. -->

# legio-workflow-yaml

[Français](README.fr.md)

This module reads a workflow described in a YAML file, without Java code. The file chains ready-made steps:
read CSV, Parquet, a database or a map, prepare the columns, check, filter, join, add up, write. The
cluster then runs the workflow like any other, with the same recovery.

To try it step by step, see [Describe a workflow in a file](../docs/guides/workflow-files.md). This is the
first version of the format, and it can still change.

## Install

Add `io.fginc.legio:legio-workflow-yaml` at the same version as Legio, on the member that submits and on all those
that compute. A `legio-server` already contains it. It brings in [`legio-workflow`](../legio-workflow/README.md),
`legio-dataset-csv`, `legio-dataset-parquet`, `legio-dataset-jdbc` and SnakeYAML Engine (300 KB, without any other
dependency). Configure the members as for [any workflow](../legio-workflow/README.md#run-a-workflow).

Give each member the directory of the files:

| Setting | Value |
| --- | --- |
| Variable `LEGIO_WORKFLOW_FILES` | A shared directory, with the same files for all the members, or a `legio:` URI |
| System property `legio.workflow.files` | The same thing. It takes precedence over the variable |

A file can neither read nor write outside this directory: absolute paths, `..` and links that lead out of it are
refused.

### Give access to a database

A file names a database, such as `ventes`. It never contains an address or a password. Each member receives them
through its environment, with the JDBC driver of the database in its libraries:

| Variable | Value |
| --- | --- |
| `LEGIO_WORKFLOW_DATABASE_VENTES_URL` | The JDBC URL, without a password. Give it a connection timeout |
| `LEGIO_WORKFLOW_DATABASE_VENTES_USER` | Optional. The account |
| `LEGIO_WORKFLOW_DATABASE_VENTES_PASSWORD` | Optional. Its password |

The system properties `legio.workflow.database.ventes.url` and `….user` take precedence over the variables. A name
has 1 to 40 lowercase letters, digits or `_`, and starts with a letter.

**Whoever submits a file can read and fill all the tables open to this account.** Use an account limited to the
tables you need.

### Protect the maps

**Whoever submits a file can read and modify all the maps of the application**, except the encrypted maps, which the
members can neither read nor fill. The internal maps of Legio and those of the frozen objects are refused.

## Check and submit

```java
var file = WorkflowFile.read(Path.of("ventes.yaml"));
file.check(Map.of("day", "2026-12-31"));      // without a cluster

var workflow = file.workflow(DurableBatches.on(node, "objects"), Map.of("day", "2026-12-31"));
Workflows.on(node, "objects").submit(workflow);
```

`check` verifies the steps, their settings, the columns, the formulas and the values. A `WorkflowFileException`
gives everything there is to correct at once, through `problems()`: the line, the step and the cause. A step that
reads a wrong step is not checked.

```
line 20, step 'grosses': in 'montnat > ${seuil}', unknown column 'montnat': did you mean 'montant'?
```

The same file with the same values gives the same workflow, whichever member submits it.

`workflow` also copies the maps that the file reads. A map that is empty, unknown, encrypted or modified during the
copy gives a `WorkflowFileException`.

### From the command line and over HTTP

A `legio-server` also receives a file from outside. It needs `LEGIO_CP_VOTERS`, `LEGIO_WORKFLOW_FILES` and
persistent `durable-objects*` maps, as for a [durable batch](../legio-batch/README.md#run-without-a-java-application).
The [guide](../docs/guides/workflow-files.md#7-run-it-on-your-cluster) gives a complete example.

| CLI | HTTP |
| --- | --- |
| `legio workflow check ventes.yaml day=2026-12-31` | `POST /workflows/check` |
| `legio workflow submit ventes.yaml day=2026-12-31` | `POST /workflows/submit` |
| `legio workflow status ventes-2026-12-31` | `GET /workflows/status?id=ventes-2026-12-31` |

```sh
curl -H "Authorization: Bearer $LEGIO_TOKEN" "$LEGIO_SERVER/workflows/submit" \
  --data-urlencode file@ventes.yaml --data-urlencode param.day=2026-12-31
```

The form contains the text of the file in `file` and one `param.<name>` per value, 1 MiB at most. Add
`?format=text` to get a response to read rather than JSON.

| Response | Cause |
| --- | --- |
| 400 | The file or a value must be corrected: `problems` gives the line, the step and the message of each mistake |
| 403 | Neither the operator token nor the [`workflow` right](../docs/reference/security.md#security) |
| 404 | `status`: no workflow has this identifier |
| 409 | The identifier already refers to another workflow. Change a parameter that is part of `workflow` |
| 503 | Voter absent, map not persistent or setting missing, named in the response |
| 504 | Unknown outcome. Send the same request again |

`check` does not look at the files, the databases or the maps. A missing data file shows up during the run, in
`status`. A map that cannot be copied is refused by `submit`, with a code 400.

## The file

| Key | Content |
| --- | --- |
| `format` | `1` |
| `workflow` | The identifier of the run: 1 to 100 unaccented letters, digits, `_` or `-` |
| `parameters` | Optional. `name: type`, or `name: { type: …, default: … }` |
| `steps` | The steps, by name: 1 to 64 unaccented letters, digits, `_` or `-`. The order does not matter |

`${name}` inserts the value of a parameter in the identifier, in a path and in a list. In a formula, it
keeps its type: a value cannot change the formula around it.

The types are `string`, `long` (or `int`, the same 64-bit type), `double`, `decimal`, `boolean` and `date`
(`2026-12-31`). A value can always be null.

Each step has a `type`. All of them except the readers have a `from`, the name of the step they read. `Join`,
`Lookup` and `Union` read several. An unknown key, a key given twice, a YAML alias and a step whose rows nobody uses
are refused. A JSON file with the same structure is accepted.

### CsvReader

| Setting | Meaning |
| --- | --- |
| `path` | A file, or a directory in which all the `.csv` files are read |
| `columns` | The columns to read and their type. The others are ignored |
| `delimiter` | `,` by default |
| `header` | `true` by default. With `false`, `columns` gives all the columns of the file, in order |
| `multiline` | `false` by default. Set it to `true` if a quoted field contains a line break |

A file larger than 64 MiB is read in several parts by several members. With `multiline: true`, a single member reads
each file. Without this setting, a line break in a field makes the step fail, whatever the size of the
file.

An empty field is null. A value that does not have the right type makes the step fail, with the file and the line.

### ParquetReader

| Setting | Meaning |
| --- | --- |
| `path` | A file, or a directory in which all the `.parquet` files are read |
| `columns` | The columns to read and their type. The others are not read from the file |

The type you give must be the type in the file: `long` for an integer, `double` for a floating-point number. An integer
can also be read as `decimal`. For another type, add a `Cast`.

Times, timestamps, unsigned integers, bytes, lists and structures cannot be read yet:
the step fails and names the column.

### JdbcReader

| Setting | Meaning |
| --- | --- |
| `database` | The name of the [database](#give-access-to-a-database) |
| `table` | A table or a view, with its schema if needed: `compta.commandes` |
| `columns` | The columns to read and their type. The others are not requested from the database |
| `ranges` | Optional. Shares the read between several tasks |

`ranges: { column: id, from: 0, to: 1000000, parts: 16 }` cuts the values of an integer column into 16 parts
read at the same time. Rows outside these bounds are read too.

An integer is read as `long` or `decimal`, a `NUMERIC` as `decimal`, or as `long` if it has nothing after the
decimal point. Times and timestamps cannot be read yet. To select rows in the database, create a view: a
`RowFilter` applies after the read.

If the database does not answer during the read, the step fails.

### MapReader

Reads the values of a map of the cluster. These values are `Row` objects, as for
[`legio-sql`](../legio-sql/README.md).

| Setting | Meaning |
| --- | --- |
| `map` | The name of the map |
| `columns` | The columns to read and their type. The others are ignored |

The key is not a column: put it in the row too if you need it. An integer is read as `long`
or `decimal`. A value of another type, or a row without the column, makes the step fail.

The map is copied at submission: stop modifying it during that time. The workflow reads this copy to the end,
even if the map changes afterwards. **The copy is made only once per workflow identifier.** To read the map
again, change the identifier, for example with a parameter: `workflow: stock-${version}`.

### RowFilter

`filter` is a condition. The step has two outputs, to be named in `from`: `grosses.filter_on` gives the rows where the
condition is true, `grosses.filter_off` gives all the others, including those where a null value prevents an answer.

### Select, Drop and Rename

| Step | Setting | Meaning |
| --- | --- | --- |
| `Select` | `columns: [ville, montant]` | Keeps only these columns, in this order |
| `Drop` | `columns: [note]` | Removes these columns |
| `Rename` | `renames: { ville: commune }` | The old name, then the new one. Two columns can swap their names |

### Apply

`columns` gives one [formula](#formulas) per computed column: `columns: { ttc: montant * 1.2 }`. A name that already
exists replaces the column, in the same place. New columns come at the end.

A formula sees the columns read, not those that the same step computes. To reuse `ttc`, add a second
`Apply`.

### Cast

| Setting | Meaning |
| --- | --- |
| `columns` | The new type of each column: `{ quantite: int }` |
| `nullOnFail` | `false` by default: a value that cannot be converted makes the step fail. With `true`, it becomes null |

Everything converts to text, a text is read as in a CSV, and numbers convert to one another. A number
is never rounded to become a `long`: 2.5 is refused. A `double` keeps the nearest value.

### Fill

`columns` gives the value that replaces the nulls: `columns: { ville: unknown, montant: 0 }`. It is a constant or a
parameter, of the type of the column.

### Distinct

Keeps identical rows only once. With `keyColumns: [ville]`, one row per city remains: the smallest,
comparing the columns from left to right, with a null value last. The result is therefore the same at each
run. Two equal numbers, such as 1.5 and 1.50, count as one.

### Check

Checks the rows, then passes them on unchanged. If a rule is broken, the step fails and the workflow
stops. The error says which rule, with an example.

| Setting | Rule |
| --- | --- |
| `notNull` | These columns always have a value: `[ville, montant]` |
| `unique` | These columns, taken together, never have the same values twice: `[id]` |
| `condition` | A [formula](#formulas) that is true for each row: `montant >= 0` |
| `rows` | The number of rows: `{ least: 1, most: 100000 }`. One of the two bounds is enough |

Give at least one rule. A `condition` that a null value prevents from being answered is not true: write
`montant >= 0 or montant is null` to accept it. For `unique`, two null values are equal, as are 1.5 and 1.50.

The steps that read a `Check` start when it has succeeded: so they write nothing wrong. Those that read
the step before it directly do not wait for it. The checked rows are kept on disk during the workflow.

The error, with the values of the example row, stays in the state of the workflow. To leave rows out without
stopping everything, use `RowFilter`.

### Aggregate

| Setting | Meaning |
| --- | --- |
| `groupBy` | The columns that form a group, at least one. Null values make a group |
| `agg` | One line per computed column: `montant: sum`, or `total: { column: montant, aggregate: sum }` to choose its name |

The computations are `sum`, `min`, `max`, `mean` and `count`. They ignore null values. A group with no other value
gives null, and 0 for `count`. The mean of a `decimal` column has four more decimal places than its values.

### Join

Puts side by side the rows of two steps that have the same values in the chosen columns.

| Setting | Meaning |
| --- | --- |
| `left`, `right` | The two steps to join |
| `keyColumns` | The columns to compare. They have the same name and the same type on both sides |
| `joinType` | The rows to keep, `inner` by default |

| `joinType` | Rows kept |
| --- | --- |
| `inner` | Those that match |
| `left`, `right`, `outer` | The same ones, plus those without a match on the left, on the right or on both sides |
| `semi` | Those on the left that have a match, only once and without the columns on the right |
| `anti` | Those on the left without a match |

The result has the columns on the left, then those on the right without the `keyColumns`. If a key comes three times
on the right, the row on the left comes out three times. A null value matches nothing, not even another null value.

Two columns cannot have the same name in the result: rename one of them first with `Rename`.

### Lookup

Completes each row with columns taken from a small table, such as the region of a city.

| Setting | Meaning |
| --- | --- |
| `from` | The rows to complete. As many come out as go in |
| `lookup` | The step that gives the table |
| `keyColumns` | The columns to compare, as for `Join` |
| `take` | The columns to add. By default, all those of the table except the `keyColumns` |

Without a match, the added columns are null. The step fails if the table gives two answers for the same
key: keep one of them with `Distinct`, or use a `Join`.

The table is copied to the members and the other rows do not move. Above 16 MiB, the cluster does a `Join`.

### Union

Puts together all the rows of several steps, without removing the duplicates: `from: [janvier, fevrier, mars]`. The
steps have the same columns, of the same type. Their order can differ: the result follows that of the first step.

### CsvWriter

| Setting | Meaning |
| --- | --- |
| `folder` | The directory to write. It receives `part-00000.csv`, then `_SUCCESS` once complete |
| `overwrite` | `false` by default: a directory that already contains a result is refused. With `true`, this result stays in place until the new one is written, and if the computation fails |
| `delimiter`, `header` | As for `CsvReader` |

The order of the rows is not guaranteed.

### ParquetWriter

| Setting | Meaning |
| --- | --- |
| `folder`, `overwrite` | As for `CsvWriter`. The file is named `part-00000.parquet` |
| `decimals` | The number of digits after the decimal point of the `decimal` columns: `{ montant: 2 }`. 10 by default, 30 at most |

The files are compressed with Snappy. Nothing is rounded: a `decimal` value that has more digits after the
decimal point than planned makes the step fail.

### JdbcWriter

Adds the rows to a table that already exists.

| Setting | Meaning |
| --- | --- |
| `database`, `table` | As for `JdbcReader` |

The columns have the names of those of the table, in unaccented letters, digits and `_`. Nothing is deleted first.

A resumed step does not add the same rows twice: the `legio_commits` table, created in the database if needed,
keeps the mark of each write. So the account must be able to create it, or it must already exist. The rows
appear in parts, and the table is complete when the step is finished.

If the database does not answer, the step waits and tries again. If it refuses a row, a column or the table, the step
fails. The error shows neither an address nor a password. The details are in the log of the member.

### MapWriter

Puts each row in a map of the cluster.

| Setting | Meaning |
| --- | --- |
| `map` | The name of the map. It is created if needed |
| `key` | The column that gives the key, of type `string`, `long` or `date` |

The value is a `Row` with all the columns, including the key. A row replaces the one that has the same key in the
map. The other entries stay.

The step fails if a key is null or comes twice. In that case, keep one row per key with `Distinct` or `Aggregate`.
The rows appear in parts, and the map is complete when the step is finished. A resumed step writes the same
rows again: do not modify these entries before the end.

To read the map in Java: `node.<String, Row>memberMap("stocks").get("stylo")`.

## Formulas

You write a formula as in SQL.

| | |
| --- | --- |
| Compare | `=`, `<>` or `!=`, `<`, `<=`, `>`, `>=`, `between … and …`, `in (…)`, `like` with `%` and `_` |
| Combine | `and`, `or`, `not`, parentheses |
| Calculate | `+`, `-`, `*`, `/`, `%` |
| Null value | `is null`, `is not null` |
| Text | `'Lyon'`, and `''` for a single quote |
| Column with an unusual name | Between backticks: `` `prix unitaire` `` |

A comparison with a null value answers neither true nor false. An overflow or a division by zero makes
the step fail. A text compared with a date is read as a date. No function is available yet.

Put the formula in quotes when it contains a comma in a step written on one line:
`{ type: RowFilter, from: ventes, filter: "ville in ('Lyon', 'Lille')" }`. On one line, a value that contains `${…}`
also needs quotes: `folder: "rapport-${version}"`.

## What the cluster runs

A step of the file is not always a step of the workflow. A reader, a filter, a join and the steps on
columns are computed on the way, with the step that follows. The cluster keeps on disk only what is worth it: a
total, a `Distinct`, a `Check`, and rows read by several steps. So `workflow status` shows `par-ville` and
`sortie`, not `ventes` or `grosses`. It also shows each `MapReader`, as an input of the workflow. The **Workflows**
page shows all the steps of the file, and says where each one is computed.

The cluster keeps the file and the values of its parameters until `forget`. Operators can read them: put
no password in the file, not even in a comment.

### Spread a large source

The members share the read by chunks. The split depends on the source:

| Source | One chunk |
| --- | --- |
| `CsvReader` | A 64 MiB part of a file. With `multiline: true`, a whole file |
| `ParquetReader` | A row group of a file |
| `JdbcReader` | A part of `ranges`. Without `ranges`, a single member reads the whole table |
| `MapReader` | A partition of the map |

`Aggregate`, `Distinct`, `Check`, `Join` and `MapWriter` then distribute the rows by their key. The other steps
compute each row where it was read. A single member writes the final result, in a single file for CSV and
Parquet.

### Change version

The classes of the steps come from the members. A running workflow finishes with the version of Legio that started it.
