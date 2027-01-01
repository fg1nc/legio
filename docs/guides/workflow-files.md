[Legio guide](../README.md) / Workflows in YAML · [Français](workflow-files.fr.md)

<!-- Keep in sync with workflow-files.fr.md. -->

# Describe a workflow in a file

A YAML file is enough to read data, filter it, add it up and write the result. There is no Java to write. The cluster shares the work and resumes it after a stop.

This is the first version of the format, and it can still change.

## 1. Run the example

At the root of the repository:

```bash
./gradlew demo -Pdemo=workflow-yaml
```

Three members read 20,000 sales, keep those above €100, then write a total per city. The output shows the file, two mistakes reported with their lines, then the report.

## 2. Write your file

Create a directory with this `stock.csv` file:

```csv
product;quantity;price
pen;12;1.20
notebook;3;4.50
eraser;;0.80
binder;40;6.00
```

Next to it, create `stock.yaml`:

```yaml
format: 1
workflow: stock-${version}
parameters:
  version: string
  minimum: { type: decimal, default: 14 }
steps:
  stock:
    type: CsvReader
    path: stock.csv
    delimiter: ;
    columns: { product: string, quantity: int, price: decimal }
  large:
    type: RowFilter
    from: stock
    filter: quantity * price > ${minimum}
  to-keep:
    type: CsvWriter
    from: large.filter_on
    folder: large-${version}
  others:
    type: CsvWriter
    from: large.filter_off
    folder: others-${version}
```

A step reads the step named in `from`. A filter has two outputs: `filter_on` for the rows that pass, `filter_off` for all the others.

## 3. Run it

```bash
./gradlew demo -Pdemo=workflow-yaml -Pfile=/path/stock.yaml -Pvalues=version=v1
```

The paths of the file start from its directory. You then find there:

- `large-v1/part-00000.csv`: `pen` and `binder`
- `others-v1/part-00000.csv`: `notebook`, and `eraser` whose quantity is missing

Add `-Pserve=600` to keep the [pages of the workflow](workflows.md) open for ten minutes after the computation. The demo prints the address to open in the browser.

For a second run, change the version: a directory already written is refused.

### See the file in the web page

In **Workflows**, the runs are listed under their file, with their parameters and their duration. Click a run:

- **Graphe** (Graph) shows the steps of the file and their links. A step in light blue has no duration of its own: its rows go straight through to another step. Click it to know which one.
- **Fichier** (File) shows the file as it was submitted. Beside each step: its rows, its duration, or the step that computes it. **Tel qu’écrit** (As written) puts the `${…}` back in place of the values.

![The file of a workflow, with what each step did](../images/workflow-file.png)

Everyone who can open this page reads the file and its parameters. **Never write a password in it.**

## 4. Correct a mistake

Replace `price >` with `prize >`, then run it again. Nothing is computed, and the message says where to look:

```
line 15, step 'large': in 'quantity * prize > ${minimum}', unknown column 'prize': did you mean 'price'?
```

## 5. Prepare the columns

Put `price` back, then add these steps at the end of the file:

```yaml
  filled: { type: Fill, from: stock, columns: { quantity: 0 } }
  amounts: { type: Apply, from: filled, columns: { amount: quantity * price } }
  report: { type: Select, from: amounts, columns: [product, amount] }
  report-file: { type: CsvWriter, from: report, folder: "report-${version}" }
```

Run it again with `-Pvalues=version=v2`. `report-v2/part-00000.csv` holds the four products and their amounts, with 0.00 for `eraser`.

Other steps drop a column (`Drop`), rename it (`Rename`), change its type (`Cast`) or remove duplicate rows (`Distinct`).

To stop the workflow when the data is not what you expect, add a `Check`, and make the next step read it:

```yaml
  checked: { type: Check, from: stock, notNull: [product], unique: [product], rows: { least: 1 } }
  filled: { type: Fill, from: checked, columns: { quantity: 0 } }
```

Nothing is written from these rows before the end of the check.

## 6. Combine two files

Next to the first file, create `shelves.csv`:

```csv
product;shelf
pen;writing
notebook;paper
binder;paper
```

Then add these steps:

```yaml
  shelves: { type: CsvReader, path: shelves.csv, delimiter: ;, columns: { product: string, shelf: string } }
  placed: { type: Lookup, from: amounts, lookup: shelves, keyColumns: [product] }
  per-shelf: { type: Aggregate, from: placed, groupBy: [shelf], agg: { amount: sum } }
  shelf-file: { type: CsvWriter, from: per-shelf, folder: "shelves-${version}" }
```

Run it with `-Pvalues=version=v3`. `shelves-v3/part-00000.csv` holds 14.40 for `writing` and 253.50 for `paper`. `eraser` is on no shelf: its amount, 0.00, is on a line without a shelf.

`Lookup` completes rows from a small table. To combine two large tables, use `Join`. To put the rows of several files one after the other, use `Union`.

To read or write Parquet instead of CSV, use `ParquetReader` and `ParquetWriter`. For a table of a database, use `JdbcReader` and `JdbcWriter`: the file only gives the name of the database, and [the members hold its address and its password](../../legio-workflow-yaml/README.md#donner-accès-à-une-base). For a map of the cluster, use `MapReader` and `MapWriter`: the map is copied when you submit the file, and the workflow reads that copy.

## 7. Run it on your cluster

The file can stay on your computer. The data must be in a directory that all the servers see.

You need three servers. Give each one these settings, with its own `LEGIO_NODE_ID` and its machine in `LEGIO_HOST`:

```bash
export LEGIO_NODE_ID=A LEGIO_HOST=machine-1 LEGIO_CP_VOTERS=A,B,C
export LEGIO_DATA_DIR=/var/lib/legio LEGIO_PERSISTENCE_SYNC=always
export LEGIO_PERSISTENT_MAPS='durable-objects*'
export LEGIO_WORKFLOW_FILES=/shared/legio
export LEGIO_HTTP_TOKEN_FILE=/run/secrets/legio-token
```

Then, from your computer, with [`legio`](../../legio-cli/README.md):

```bash
export LEGIO_SERVER=https://machine-1:8080 LEGIO_TOKEN_FILE=legio-token
legio workflow check stock.yaml version=v1
legio workflow submit stock.yaml version=v1
legio workflow status stock-v1
```

`check` lists the mistakes with their lines and computes nothing. `submit` starts the run and returns at once. `status` shows where each step stands, and why one failed.

If the answer to `submit` is lost, run the same command again: the computation takes place only once. To let someone run files without the operator token, create a token with the [`workflow` right](../reference/security.md#security).

### From a Java application

```java
var file = WorkflowFile.read(Path.of("stock.yaml"));
var workflow = file.workflow(DurableBatches.on(node, "objects"), Map.of("version", "v1"));
Workflows.on(node, "objects").submit(workflow);
```

Each member needs the `legio-workflow-yaml` module and the directory of the files, given by `LEGIO_WORKFLOW_FILES`. A `legio-server` already contains the module. Then follow the run as for [any workflow](workflows.md#4-submit-and-follow).

All the steps, their settings and the formulas are described in the [module reference](../../legio-workflow-yaml/README.md) (in French).
