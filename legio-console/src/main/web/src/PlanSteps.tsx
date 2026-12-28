import type { ReactNode } from "react";
import { and, NoCopy, strategy } from "./Joins";
import { Ignored } from "./Result";
import type { Joins, Plan, Step } from "./types";

/** The plan of a query that has not run, in the words of the query. */
export function PlanSteps({ plan }: { plan: Plan }) {
  return (
    <>
      <h2>Plan prévu</h2>
      <Ignored columns={plan.ignored} />
      <ol className="sql-steps">
        {plan.steps.map((step, i) => {
          const [title, detail] = describe(step, plan.requested);
          return <li key={i}><strong>{title}</strong>{step.stage !== undefined && <small>étape #{step.stage}</small>}{detail}</li>;
        })}
      </ol>
      <details><summary>Plan technique</summary><pre className="sql-plan">{plan.plan}</pre></details>
    </>
  );
}

function describe(s: Step, requested: Joins): [title: string, detail: ReactNode] {
  switch (s.kind) {
    case "read":
      return [`Lire ${s.table}` + (s.name === s.table ? "" : `, nommée ${s.name}`), <>
        {s.columns.length > 0 ? <Values label="Colonnes" values={s.columns} />
          : <div className="note">Aucune colonne : la requête compte seulement les lignes.</div>}
        <Conditions label="Filtre transmis à la source" all={s.pushed} />
        <Conditions label="Filtre appliqué par le cluster" all={s.remaining} />
      </>];
    case "filter":
      return ["Filtrer les lignes", <Conditions label="Condition" all={s.conditions} />];
    case "join": {
      const kept = { INNER: null, LEFT: and(s.left), RIGHT: and(s.right), FULL: "chaque côté" }[s.type];
      return [`Joindre ${and(s.left)} avec ${and(s.right)}`, <>
        <Conditions label="Égalité" all={s.equalities} />
        <Conditions label="Autre condition" all={s.conditions} />
        {kept && <div className="note">Garde aussi les lignes sans correspondance de {kept}.</div>}
        <div className="note">Choix prévu : {strategy(s, s.strategy)}.</div>
        <NoCopy requested={requested} planned={s.strategy} />
      </>];
    }
    case "group":
      return [s.keys.length > 0 ? "Regrouper" : "Réunir toutes les lignes en un groupe",
        <><Values label="Par" values={s.keys} /><Values label="Calculer" values={s.aggregates} /></>];
    case "having":
      return ["Garder une partie des groupes", <Conditions label="Condition" all={s.conditions} />];
    case "result":
      return ["Rendre le résultat",
        <Values label="Colonnes" values={s.columns.map(c => c.name === c.expression ? c.name : `${c.name} = ${c.expression}`)} />];
  }
}

function Values({ label, values }: { label: string; values: string[] }) {
  return values.length > 0 && <div><span className="note">{label} : </span><code>{values.join(", ")}</code></div>;
}

/** A line each: on the same one, a condition that holds an OR would read as another. */
function Conditions({ label, all }: { label: string; all: string[] }) {
  return all.length > 0 && <div><span className="note">{label} : </span>
    {all.map((c, i) => <code key={i} className={all.length > 1 ? "one" : undefined}>{c}</code>)}</div>;
}
