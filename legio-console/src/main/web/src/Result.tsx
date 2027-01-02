import { count, place, seconds, sqlMessage } from "./format";
import { JoinRuns } from "./Joins";
import type { Run } from "./types";

type Show = (line: number, column: number) => void;

/** The query of the session: its progress, its rows or why it has none. */
export function Result({ run, onCancel, onShow }: { run: Run; onCancel(id: string): void; onShow: Show }) {
  switch (run.state) {
    case "none":
      return <p className="note">Le résultat s’affichera ici.</p>;
    case "running": {
      const { id } = run;
      return (
        <div className="toolbar" role="status">
          <span>{run.job ? "Calcul en cours" : "Préparation"}, {seconds(run.millis)}</span>
          {id && <button type="button" onClick={() => onCancel(id)}>Annuler</button>}
          <JobLink job={run.job} />
        </div>
      );
    }
    case "failed":
      return <><Problem message={run.error} onShow={onShow} /><Ignored columns={run.ignored} /><JobLink job={run.job} /></>;
    case "cancelled":
      return <p role="status">Requête annulée.</p>;
    case "timeout":
      return <p className="error" role="alert">Requête arrêtée : elle dépasse la durée permise.</p>;
    case "done":
      return <Rows run={run} />;
  }
}

function Rows({ run }: { run: Extract<Run, { state: "done" }> }) {
  const numeric = run.columns.map(c => /^(INTEGER|BIGINT|DOUBLE|DECIMAL)/.test(c.type) ? "num" : undefined);
  const read = run.truncated ? `Aperçu : les ${run.rows.length} premières lignes` : count(run.rows.length, "ligne", "lignes");
  return (
    <>
      <div className="toolbar" role="status"><span>{read}, en {seconds(run.millis)}</span><JobLink job={run.job} /></div>
      <Ignored columns={run.ignored} />
      {run.joins && run.runs && <JoinRuns requested={run.requested} joins={run.joins} runs={run.runs} />}
      <div className="table-scroll sql-rows">
        <table>
          <thead>
            <tr>{run.columns.map((c, i) => <th key={i} scope="col" className={numeric[i]}>{c.name}<small>{c.type}</small></th>)}</tr>
          </thead>
          <tbody>
            {run.rows.map((row, r) => <tr key={r}>{row.map((v, i) => <td key={i} className={numeric[i]}><Value value={v} /></td>)}</tr>)}
          </tbody>
        </table>
      </div>
    </>
  );
}

function Value({ value }: { value: string | null }) {
  if (value === null) return <span className="sql-null">NULL</span>;
  return value === "" ? <span className="sql-null">(vide)</span> : value;
}

const JobLink = ({ job }: { job?: string }) => job && <a href={"#datasets/" + encodeURIComponent(job)}>Voir l’exécution</a>;

export function Problem({ message, onShow }: { message: string; onShow: Show }) {
  const at = place(message), text = sqlMessage(message);
  return (
    <div className="sql-problem" role="alert">
      <p>{text}</p>
      {at && <button type="button" onClick={() => onShow(at.line, at.column)}>Aller à la ligne {at.line}, colonne {at.column}</button>}
      {text !== message && <details><summary>Détails techniques</summary><p>{message}</p></details>}
    </div>
  );
}

/** SELECT * leaves these columns out: without a word, the result would look complete. */
export function Ignored({ columns }: { columns?: string[] }) {
  return columns && <p className="note">{columns.length > 1 ? "Colonnes ignorées, de types non pris en charge"
    : "Colonne ignorée, de type non pris en charge"} : {columns.join(", ")}.</p>;
}
