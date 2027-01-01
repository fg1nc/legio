import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { post } from "../post";

type State = "WAITING" | "RUNNING" | "SUCCEEDED" | "FAILED" | "CANCELLED" | "EXPIRED" | "SUSPENDED";

/** One entry of /api/jobs, written by Registrations.java. */
interface Job {
  id: string;
  kind: "JOB" | "CRON" | "SERVICE";
  state: State;
  attempts: number;
  completedSteps: number;
  steps: number;
  /** Zero when the job can start at once. */
  dueMillis: number;
  /** When a CRON runs, as Schedule.java writes it: a cron expression, "@rate PT30S PT0S" or "@delay PT5M PT0S". */
  cron?: string;
  owner?: string;
  error?: string;
}
interface Registrations { member: string; jobs: Job[] }

/** When the last answer came, or when the screen opened. Late: the request took more than two periods. */
interface Answer { at: number; late: boolean }

/** What the page around gives. */
export interface Host {
  /** Outside the view: the panel of details, on its right. */
  panel: HTMLElement;
  /** Shows or hides that panel. */
  showPanel(shown: boolean): void;
  /** False while another tab is open. */
  visible(): boolean;
  memberName(uuid: string): string;
}

const PERIOD = 2000;
/** How long an answer may take. */
const LIMIT = 10000;
const STATES: Record<State, [color: string, text: string]> = {
  WAITING: ["", "en attente"],
  RUNNING: ["warn", "en cours"],
  SUCCEEDED: ["ok", "réussi"],
  FAILED: ["bad", "échoué"],
  CANCELLED: ["", "annulé"],
  EXPIRED: ["", "résultat expiré"],
  SUSPENDED: ["bad", "suspendu"],
};
const KINDS = { JOB: "Calcul", CRON: "Planifié", SERVICE: "Service" };
const ENDED: State[] = ["SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED"];

export function JobsScreen({ host }: { host: Host }) {
  const [list, setList] = useState<Registrations>();
  const [answer, setAnswer] = useState<Answer>(() => ({ at: Date.now(), late: false }));
  const [error, setError] = useState<string>();
  const [selected, setSelected] = useState<string>();
  const [refused, setRefused] = useState<string>();
  const [acting, setActing] = useState(false);
  const pending = useRef<AbortController>(undefined);

  /** Reads the list. Only after an action does it overtake a request on its way, whose answer shows the job as it was before. */
  const refresh = useCallback(async (overtake = false) => {
    if (pending.current && !overtake) return;
    pending.current?.abort();
    const request = pending.current = new AbortController(), sent = Date.now();
    const signal = AbortSignal.any([request.signal, AbortSignal.timeout(LIMIT)]);
    try {
      const value = await api<Registrations>("/api/jobs", { signal });
      signal.throwIfAborted();
      setList(value);
      setError(undefined);
      setAnswer({ at: Date.now(), late: Date.now() - sent > 2 * PERIOD });
    } catch (e) {
      const { name, message } = e as Error;
      if (!request.signal.aborted) setError(name === "TimeoutError" ? `aucune réponse en ${LIMIT / 1000} s, nouvel essai en cours.` : message);
    } finally {
      if (pending.current === request) pending.current = undefined;
    }
  }, []);
  useEffect(() => {
    refresh();
    const timer = setInterval(() => { if (host.visible()) refresh(); }, PERIOD);
    return () => clearInterval(timer);
  }, [host, refresh]);

  const job = list?.jobs.find(j => j.id === selected);
  const shown = !!job;
  useEffect(() => host.showPanel(shown), [host, shown]);

  function select(id: string | undefined) {
    setSelected(id);
    setRefused(undefined);
  }

  async function act(action: "cancel" | "remove", question: string) {
    if (!job || !confirm(question)) return;
    setActing(true);
    setRefused(undefined);
    try {
      await post("/api/jobs/" + action, { id: job.id });
    } catch (e) {
      setRefused((e as Error).message);
    }
    await refresh(true);
    setActing(false);
  }

  if (!list) return error ? <p className="error" role="alert">Calculs indisponibles : {error}</p> : <>
    <p className="note">Chargement…</p>
    <Age answer={answer} text="Aucune réponse de la console depuis" />
  </>;
  const suspended = list.jobs.find(j => j.state === "SUSPENDED");
  return (
    <>
      <Age answer={answer} text="Liste reçue il y a" error={error} />
      {suspended && <Suspension reason={suspended.error ?? ""} />}
      {list.jobs.length === 0 ? <div className="empty">Aucun calcul visible depuis cette console.</div> : (
        <div className="table-scroll">
          <table>
            <thead><tr>{["Nom", "Type", "État", "Avancement", "Membre"].map(t => <th key={t} scope="col">{t}</th>)}</tr></thead>
            <tbody>
              {list.jobs.map(j => (
                <tr key={j.id} className={j.id === selected ? "go selected" : "go"} onClick={() => select(j.id === selected ? undefined : j.id)}>
                  <td><button type="button" className="name mono">{j.id}</button></td>
                  <td>{kind(j)}</td>
                  <td><Badge state={j.state} /></td>
                  <td>{due(j) ?? (j.kind === "JOB" ? steps(j) : "—")}</td>
                  <td>{j.owner ? host.memberName(j.owner) : "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="note">Un calcul détaché n’apparaît que si cette console peut le lire : il nomme <span className="mono">{list.member}</span> dans
        readableBy ou controlledBy, ou elle l’a soumis.</p>
      {job && createPortal(
        <Detail job={job} host={host} acting={acting} refused={refused} onClose={() => select(undefined)}
          onCancel={() => act("cancel", `Annuler ${job.id} ? Il ne pourra pas reprendre.`)}
          onRemove={() => act("remove", removal(job))} />, host.panel)}
    </>
  );
}

function Detail({ job, host, acting, refused, onClose, onCancel, onRemove }: {
  job: Job; host: Host; acting: boolean; refused?: string; onClose(): void; onCancel(): void; onRemove(): void;
}) {
  const suspended = job.state === "SUSPENDED", time = due(job);
  const cancellable = job.kind !== "SERVICE" && !ENDED.includes(job.state);
  return (
    <>
      <div className="side-head">
        <h2 className="mono">{job.id}</h2>
        <button type="button" className="dismiss" aria-label="Fermer le détail" onClick={onClose}><i className="oi oi-x" aria-hidden="true" /></button>
      </div>
      <dl>
        <Fact name="État"><Badge state={job.state} /></Fact>
        <Fact name="Type">{kind(job)}</Fact>
        {job.kind === "JOB" && <Fact name="Étapes validées">{job.completedSteps} sur {job.steps}</Fact>}
        <Fact name="Membre">{job.owner ? host.memberName(job.owner) : "aucun"}</Fact>
        <Fact name="Tentatives">{job.attempts}</Fact>
        {time && <Fact name="Prochaine fois">{time}</Fact>}
      </dl>
      {suspended ? <p className="note">Impossible d’annuler ou de supprimer de ce côté de la coupure. Faites-le depuis l’autre côté, ou
        attendez le retour du réseau.</p> : job.error && <p className="error">{job.error}</p>}
      {refused && <p className="error" role="alert">{refused}</p>}
      <div className="toolbar">
        {cancellable && <button type="button" disabled={acting || suspended} onClick={onCancel}>Annuler le calcul</button>}
        <button type="button" disabled={acting || suspended} onClick={onRemove}>Supprimer</button>
      </div>
      {cancellable && !suspended && <p className="note">L’annulation garde le calcul dans la liste. Les écritures déjà faites restent.</p>}
    </>
  );
}

/**
 * Why the list no longer changes, and its age: shown on an error or after two periods without an answer. It stays while the
 * answers come late, so that the table does not move at each of them.
 */
function Age({ answer, text, error }: { answer: Answer; text: string; error?: string }) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  const seconds = Math.max(0, Math.floor((now - answer.at) / 1000));
  if (!error && !answer.late && seconds * 1000 <= 2 * PERIOD) return null;
  return (
    <div className="notice">
      {error && <span role="alert">Liste figée : {error}{/[.?!]$/.test(error) ? " " : ". "}</span>}
      {text} {seconds < 120 ? `${seconds} s` : `${Math.floor(seconds / 60)} min`}.{!error && " Actualisation en cours."}
    </div>
  );
}

const Fact = ({ name, children }: { name: string; children: ReactNode }) => <><dt>{name}</dt><dd>{children}</dd></>;

function Badge({ state }: { state: State }) {
  const [color, text] = STATES[state];
  return <span className={"badge " + color}>{text}</span>;
}

/** `reason` is the text of Majority.java; it is shown as it is if its form changes. */
function Suspension({ reason }: { reason: string }) {
  const [, seen, total, missing] = /sees (\d+) of the (\d+) data members.*missing: (.+)$/.exec(reason) ?? [];
  return (
    <div className="notice" role="alert">
      <strong>Calculs détachés suspendus de ce côté de la coupure.</strong>{" "}
      {missing ? `Ce côté voit ${seen} membre${Number(seen) > 1 ? "s" : ""} de données sur ${total}. Manquent : ${missing}.` : reason}{" "}
      L’autre côté les poursuit s’il a la majorité. Ici, ils reprendront seuls au retour du réseau.
    </div>
  );
}

const kind = (job: Job) => KINDS[job.kind] + (job.cron ? ", " + when(job.cron) : "");
function when(schedule: string) {
  const [mode, interval] = schedule.split(" ");
  if (mode === "@rate") return "période de " + duration(interval);
  if (mode === "@delay") return "pause de " + duration(interval);
  return schedule + " (UTC)";
}
/** "PT1H2.5S" gives "1 h 2,5 s". */
const duration = (iso: string) => iso.slice(2).replace("H", " h ").replace("M", " min ").replace("S", " s").replace(".", ",").trim();
const steps = (job: Job) => `${job.completedSteps} étape${job.completedSteps > 1 ? "s" : ""} sur ${job.steps}`;
const due = (job: Job) => job.dueMillis > 0 && job.state === "WAITING" ? new Date(job.dueMillis).toLocaleString("fr-FR") : undefined;

function removal(job: Job) {
  if (job.kind === "CRON") return `Supprimer ${job.id} ? Il ne sera plus lancé.`;
  if (job.kind === "SERVICE") return `Supprimer ${job.id} ? Le service s’arrête.`;
  return `Supprimer ${job.id} ? Son résultat est perdu` + (ENDED.includes(job.state) ? "." : " et le calcul s’arrête.");
}
