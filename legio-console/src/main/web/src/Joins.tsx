import { seconds } from "./format";
import type { Joined, Joins, Measured, Strategy } from "./types";

export const CHOICES: Record<Joins, string> = {
  AUTO: "choix automatique",
  COPY: "copier la petite table",
  REDISTRIBUTE: "redistribuer les deux tables",
};

export const and = (names: string[]) => names.join(" et ");

export const strategy = (join: { left: string[]; right: string[] }, chosen: Strategy) => ({
  COPY_LEFT: `copier ${and(join.left)} sur chaque membre`,
  COPY_RIGHT: `copier ${and(join.right)} sur chaque membre`,
  REDISTRIBUTE: "redistribuer les deux côtés entre les membres",
}[chosen]);

/** Why a join the user wants copied is not. */
export function NoCopy({ requested, planned }: { requested: Joins; planned: Strategy }) {
  return requested === "COPY" && planned === "REDISTRIBUTE" && <div className="note">Copie impossible : la taille des
    tables est inconnue ou dépasse 64 Mio, ou la jointure doit garder des lignes sans correspondance.</div>;
}

/** What the joins of a query did, and its last run with each choice. */
export function JoinRuns({ requested, joins, runs }: { requested: Joins; joins: Joined[]; runs: Measured[] }) {
  const abandoned = runs.find(r => r.requested === requested)?.abandoned;
  return (
    <section className="sql-runs" aria-label="Jointures">
      <h3>Jointures</h3>
      {joins.map((join, i) => (
        <div key={i}>
          <strong>{and(join.left)} avec {and(join.right)}</strong>
          <div>Prévu : {strategy(join, join.planned)}. Utilisé : {join.used ? strategy(join, join.used) : "non connu"}.</div>
          <NoCopy requested={requested} planned={join.planned} />
        </div>
      ))}
      {abandoned && <p className="note">Copie abandonnée : une table lue dépasse la limite. La requête a recommencé en
        redistribuant toutes les tables. Les mesures comptent les deux essais.</p>}
      <div className="table-scroll">
        <table>
          <thead>
            <tr><th scope="col">Choix demandé</th><th scope="col">Stratégie utilisée</th>
              <th scope="col" className="num">Durée du calcul</th><th scope="col" className="num">Écrit pour l’échange</th>
              <th scope="col" className="num">Reçu d’autres membres</th></tr>
          </thead>
          <tbody>
            {runs.map(r => (
              <tr key={r.requested} aria-current={r.requested === requested || undefined}>
                <td>{CHOICES[r.requested]}{r.requested === requested && " (ce résultat)"}</td>
                <td>{used(r)}</td>
                <td className="num">{seconds(r.millis)}</td>
                <td className="num"><Volume value={r.writtenBytes} /></td>
                <td className="num"><Volume value={r.receivedBytes} /></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {runs.length === 1 && <p className="note">Exécutez la même requête avec un autre choix de jointures pour comparer.</p>}
    </section>
  );
}

function used({ used, abandoned }: Measured) {
  if (!used) return "non connue";
  if (abandoned) return "redistribution, après une copie abandonnée";
  const copies = used.filter(s => s !== "REDISTRIBUTE").length;
  return copies === 0 ? "redistribution" : copies === used.length ? "copie" : "copie et redistribution";
}

const Volume = ({ value }: { value?: number }) =>
  value === undefined ? <span className="note">non mesuré</span> : bytes(value);
