// What the editor suggests at a place of the query.
import { identifier, location, tableName } from "./names";
import type { Table, TableColumn } from "./types";

// What legio-sql accepts, and nothing else: the editor must not suggest what the query would be refused for.
const KEYWORDS = ["SELECT", "FROM", "WHERE", "GROUP BY", "HAVING", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "ON", "AS",
  "AND", "OR", "NOT", "IN", "BETWEEN", "IS NULL", "IS NOT NULL", "IS DISTINCT FROM", "IS NOT DISTINCT FROM", "TRUE", "FALSE", "NULL",
  "CASE", "WHEN", "THEN", "ELSE", "END"];
/** With the places to fill in, in the syntax of Monaco's snippets. */
const FUNCTIONS = { "COUNT(*)": "COUNT(*)", COUNT: "COUNT($0)", SUM: "SUM($0)", AVG: "AVG($0)", MIN: "MIN($0)", MAX: "MAX($0)",
  COALESCE: "COALESCE($1, $0)", CAST: "CAST($1 AS $0)", DATE: "DATE '$0'" };

const NAME = String.raw`(?:"((?:[^"]|"")*)"|([\p{L}\w$]+))`;
const SOURCES = new RegExp(String.raw`\b(?:from|join)\s+${NAME}`
  + String.raw`(?:\s+(?:as\s+)?(?!(?:as|join|left|right|full|inner|on|where|group|having)\b)${NAME})?`, "giu");
const OWNER = new RegExp(NAME + String.raw`\.$`, "u");
const unquote = (inQuotes: string | undefined, plain: string | undefined) => inQuotes?.replaceAll('""', '"') ?? plain;

export interface Names {
  tables: Table[];
  columns(table: Table): Promise<TableColumn[]>;
}

export interface Suggestion {
  kind: "Struct" | "Field" | "Variable" | "Keyword" | "Function";
  label: string;
  detail?: string;
  insertText: string;
  filterText: string;
  sortText: string;
}

export interface Suggestions {
  /** Where the text they replace starts. */
  start: number;
  /** That text starts with a double quote, not closed before the caret. */
  quoted: boolean;
  items: Suggestion[];
}

/** What can follow `before`, the start of the query `text`; null for nothing. */
export async function suggest(text: string, before: string, afterSpace: boolean, names: Names): Promise<Suggestions | null> {
  let quote = -1;
  for (const m of before.matchAll(/'[^']*('|$)|"[^"\n]*("|$)|--[^\n]*/g)) {
    if (m.index + m[0].length < before.length) continue;
    if (m[0][0] === "-" || (m[0][0] === "'" && !m[1])) return null;
    if (m[0][0] === '"' && !m[2]) quote = m.index;
  }
  const quoted = quote >= 0;
  const start = quoted ? quote : before.length - /[\p{L}\w$]*$/u.exec(before)![0].length;
  const head = before.slice(0, start);
  const items: Suggestion[] = [];
  const add = (kind: Suggestion["kind"], order: number, label: string, sql: string, detail?: string, search = label) =>
    items.push({ kind, sortText: order + label, label, detail, insertText: quoted && sql[0] !== '"' ? `"${sql}"` : sql,
      filterText: quoted ? `"${search}"` : label });

  if (/\b(?:from|join)\s+$/i.test(head)) {
    for (const t of names.tables) add("Struct", 0, t.name, tableName(t, names.tables), location(t), `${t.name} ${location(t)}`);
    return { start, quoted, items };
  }
  if (afterSpace) return null;

  const sources = [...text.matchAll(SOURCES)].map(m => {
    const table = unquote(m[1], m[2])!, alias = unquote(m[3], m[4]);
    const path = table.replace(/^legio:\/+/, "").replace(/\/$/, "");
    const known = names.tables.filter(t => t.path === path || t.name.toLowerCase() === table.toLowerCase());
    return { name: alias ?? table, alias, table: known.length === 1 ? known[0] : undefined };
  });
  const owner = OWNER.exec(head);
  const ownerName = owner && unquote(owner[1], owner[2])!.toLowerCase();
  const wanted = owner ? sources.filter(s => s.name.toLowerCase() === ownerName) : sources;
  const columns = await Promise.all(wanted.map(s => s.table ? names.columns(s.table) : []));
  columns.forEach((all, i) => {
    for (const c of all) if (!c.unsupported) add("Field", 0, c.name, identifier(c.name), `${c.type}, ${wanted[i].name}`);
  });
  if (!owner && !quoted) {
    for (const s of sources) if (s.alias) add("Variable", 1, s.alias, identifier(s.alias), s.table?.name);
    for (const [name, snippet] of Object.entries(FUNCTIONS)) add("Function", 2, name, snippet);
    for (const word of KEYWORDS) add("Keyword", 3, word, word);
  }
  return { start, quoted, items };
}
