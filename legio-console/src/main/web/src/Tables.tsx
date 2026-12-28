import { Fragment, useEffect } from "react";
import { count } from "./format";
import { location } from "./names";
import type { Table, TableDetail, TableList } from "./types";
import type { Detail } from "./useTables";

interface Actions {
  read(path: string): void;
  onColumn(name: string): void;
  onQuery(table: Table): void;
}

interface Props extends Actions {
  list: { value?: TableList; error?: string };
  details: ReadonlyMap<string, Detail>;
  opened: ReadonlySet<string>;
  onToggle(path: string, open: boolean): void;
}

export function Tables({ list: { value, error }, details, opened, onToggle, ...actions }: Props) {
  return (
    <nav className="sql-tables" aria-label="Tables">
      {error ? <p className="error">Tables indisponibles : {error}</p>
        : !value ? <p className="note">Chargement…</p>
        : value.tables.length === 0
          && <p className="note">Aucune table : ni fichier Parquet, ni map déclarée, ni base configurée. Chargez un fichier, ou donnez une URL dans la requête.</p>}
      {value?.tables.map((t, i) => (
        <Fragment key={t.path}>
          {database(t) && database(t) !== database(value.tables[i - 1]) && <p className="note">Base {database(t)}</p>}
          <details title={location(t)} open={opened.has(t.path)} onToggle={e => onToggle(t.path, e.currentTarget.open)}>
            <summary>{t.name}</summary>
            {opened.has(t.path) && <Columns table={t} detail={details.get(t.path)} {...actions} />}
          </details>
        </Fragment>
      ))}
      {value?.errors?.map(e => <p key={e} className="error">{e}</p>)}
      {value && !value.complete && <p className="note">Recherche arrêtée avant la fin : certaines tables peuvent manquer.</p>}
    </nav>
  );
}

function Columns({ table, detail, read, onColumn, onQuery }: Actions & { table: Table; detail?: Detail }) {
  useEffect(() => { if (!detail) read(table.path); }, [detail, read, table.path]);
  if (!detail) return <p className="note">Chargement…</p>;
  if (!detail.value) return <p className="error">{detail.error}</p>;
  const { columns } = detail.value;
  const different = detail.value.kind ? undefined : detail.value.different;
  return (
    <>
      <ul>
        {columns.map(c => (
          <li key={c.name}>
            <button type="button" disabled={!!c.unsupported} onClick={() => onColumn(c.name)}
              title={c.unsupported ? "Type non pris en charge par les requêtes" : "Insérer dans la requête"}>
              {c.name}<small>{c.unsupported ? c.unsupported + ", non pris en charge" : c.type}</small>
            </button>
          </li>
        ))}
      </ul>
      <p className="note">{size(detail.value)}</p>
      {different && <p className="error">{different} n’a pas les mêmes colonnes que le premier fichier : interrogez un seul
        fichier, ou rangez-les dans des dossiers séparés.</p>}
      <button type="button" onClick={() => onQuery(table)}>Nouvelle requête</button>
    </>
  );
}

const database = (table?: Table) => table?.kind === "jdbc" ? table.database : undefined;

const size = (detail: TableDetail) => detail.kind === "map" ? `Map, ${count(detail.rows, "ligne", "lignes")}`
  : detail.kind === "jdbc" ? `Table de la base ${detail.database}`
  : `${count(detail.files, "fichier", "fichiers")}, ${count(detail.rows, "ligne", "lignes")}`
    + (detail.checked < detail.files ? ` dans les ${detail.checked} premiers` : "");
