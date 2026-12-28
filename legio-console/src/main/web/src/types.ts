// The answers of /api/sql/, written by SqlQueries.java and ParquetTables.java.

/** Parquet files at a path of legio:/, or a map or a database table, whose path starts with "map:" or "jdbc:". */
export type Table = { name: string; path: string } & (
  { kind?: undefined; files: number } | { kind: "map" } | { kind: "jdbc"; database: string });
/** errors: the databases that did not answer. */
export interface TableList { tables: Table[]; errors?: string[]; complete: boolean }

/** A column has a type, or the name of the type the queries cannot read. */
export interface TableColumn { name: string; type?: string; unsupported?: string }
export type TableDetail = { path: string; columns: TableColumn[] } & (
  | { kind: "map"; rows: number }
  | { kind: "jdbc"; database: string }
  | {
      kind?: undefined;
      rows: number;
      files: number;
      checked: number;
      /** The first file whose columns are not those of the first one. */
      different?: string;
    });

export interface Column { name: string; type: string }

/** How the user asks tables to be joined. */
export type Joins = "AUTO" | "COPY" | "REDISTRIBUTE";
export type Strategy = "COPY_LEFT" | "COPY_RIGHT" | "REDISTRIBUTE";
/** A join of the query that ran. used: absent when it is not known. */
export interface Joined { left: string[]; right: string[]; planned: Strategy; used?: Strategy }
/** The last run of the query for a choice. What was not measured is absent; 0 is a measure. */
export interface Measured {
  requested: Joins;
  millis: number;
  used?: Strategy[];
  /** A table was too large to be copied once read: the query ran again. */
  abandoned: boolean;
  writtenBytes?: number;
  receivedBytes?: number;
}

interface Ended { id: string; millis: number; job?: string; ignored?: string[]; requested: Joins }
export type Run =
  | { state: "none" }
  /** Without an id until the console has answered. */
  | { state: "running"; millis: number; id?: string; job?: string }
  | Ended & { state: "failed"; error: string }
  | Ended & { state: "cancelled" | "timeout" }
  | Ended & { state: "done"; columns: Column[]; rows: (string | null)[][]; truncated: boolean; joins?: Joined[]; runs?: Measured[] };

export type Step = { stage?: number } & (
  | { kind: "read"; table: string; name: string; columns: string[]; pushed: string[]; remaining: string[] }
  | { kind: "filter" | "having"; conditions: string[] }
  | {
      kind: "join";
      type: "INNER" | "LEFT" | "RIGHT" | "FULL";
      strategy: Strategy;
      left: string[];
      right: string[];
      equalities: string[];
      conditions: string[];
    }
  | { kind: "group"; keys: string[]; aggregates: string[] }
  | { kind: "result"; columns: { name: string; expression: string }[] });
export interface Plan { requested: Joins; steps: Step[]; plan: string; ignored?: string[] }
