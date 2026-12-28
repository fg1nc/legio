import type { Table } from "./types";

const RESERVED = new Set(("all and any as avg between by case cast count cross current date day default desc distinct else end "
  + "exists false from full group having hour in inner interval is join language left like limit max measure min minute "
  + "month natural next not null offset on or order outer position range result right row rows second select set some "
  + "start sum system table then time timestamp to true union unique user using value values when where with year").split(" "));

export const quoted = (name: string) => `"${name.replaceAll('"', '""')}"`;

/** The name of a column or an alias, as a query writes it. */
export const identifier = (name: string) =>
  /^[a-z_][a-z0-9_]*$/i.test(name) && !RESERVED.has(name.toLowerCase()) ? name : quoted(name);

/** Where a table is, as a query writes it between quotes. */
export const location = (table: Table) => table.kind ? table.path : "legio:/" + table.path;

/** A table by its name, or by its location when another table has the same name. */
export function tableName(table: Table, tables: Table[]) {
  const same = tables.filter(t => t.name.toLowerCase() === table.name.toLowerCase()).length;
  return same === 1 ? identifier(table.name) : quoted(location(table));
}
