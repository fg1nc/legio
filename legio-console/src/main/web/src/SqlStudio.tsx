import { useCallback, useEffect, useImperativeHandle, useRef, useState, type Ref } from "react";
import { createPortal } from "react-dom";
import { Editor, type EditorHandle } from "./Editor";
import { place, sqlMessage } from "./format";
import { CHOICES } from "./Joins";
import { identifier, quoted, tableName } from "./names";
import { PlanSteps } from "./PlanSteps";
import { post } from "./post";
import { Problem, Result } from "./Result";
import { Tables } from "./Tables";
import type { Joins, Plan } from "./types";
import { useRun } from "./useRun";
import { useTables } from "./useTables";

export interface StudioHandle {
  /** Prepares a query on one file or directory of a tree. */
  open(path: string): void;
}

/** What takes the place of the result of the last query. */
type Notice = { loading: string } | { problem: string } | { plan: Plan };

export function SqlStudio({ ref, actions }: { ref: Ref<StudioHandle>; actions: HTMLElement }) {
  const { list, details, read, refresh } = useTables();
  const [opened, setOpened] = useState<ReadonlySet<string>>(new Set());
  const [notice, setNotice] = useState<Notice | null>(null);
  const [joins, setJoins] = useState<Joins>("AUTO");
  const [explaining, setExplaining] = useState(false);
  const onError = useCallback((problem: string) => setNotice({ problem }), []);
  const { run, start, cancel } = useRun(onError);
  const editor = useRef<EditorHandle>(null), file = useRef<HTMLInputElement>(null);
  const sent = useRef<string>(null);

  const tables = list.value?.tables ?? [];
  const busy = run.state === "running" || explaining;
  const problem = notice ? "problem" in notice && notice.problem : run.state === "failed" && run.error;

  useEffect(() => { refresh(); }, [refresh]);
  useEffect(() => {
    const at = problem && place(problem);
    if (at && editor.current!.text() === sent.current) editor.current!.mark(at.line, at.column, sqlMessage(problem));
  }, [problem, run]);

  const query = (from: string) => editor.current!.set(`SELECT *\nFROM ${from}`);
  useImperativeHandle(ref, () => ({ open: path => query(quoted("legio:/" + path)) }), []);

  /** The query to send, or null. Its start is kept as it is: the errors give lines and columns. */
  function ask() {
    if (busy) return null;
    const text = editor.current!.text(), sql = text.trimEnd().replace(/;$/, "");
    if (!sql.trim()) return null;
    sent.current = text;
    editor.current!.unmark();
    setNotice(null);
    return sql;
  }

  function execute() {
    const sql = ask();
    if (sql) start(sql, joins);
  }

  async function explain() {
    const sql = ask();
    if (!sql) return;
    setExplaining(true);
    try {
      setNotice({ plan: await post<Plan>("/api/sql/explain", { sql, joins }) });
    } catch (e) {
      onError((e as Error).message);
    }
    setExplaining(false);
  }

  function toggle(path: string, open: boolean) {
    setOpened(old => {
      if (old.has(path) === open) return old;
      const paths = new Set(old);
      if (open) paths.add(path);
      else paths.delete(path);
      return paths;
    });
  }

  /** A Parquet file of this computer becomes a table: a directory of its own in the console's file tree. */
  async function upload(chosen: File) {
    const name = chosen.name.replace(/\.parquet$/i, "");
    if (tables.some(t => !t.kind && t.path.endsWith("/tables/" + name)) && !confirm(`Remplacer la table ${name} ?`)) return;
    setNotice({ loading: chosen.name });
    try {
      const stored = await api<{ path: string }>(withToken("/api/files/content", { path: `tables/${name}/${name}.parquet` }),
        { method: "PUT", body: chosen });
      const { tree } = await api<{ tree: string }>(withToken("/api/files", { path: "tables" }));
      const all = await refresh();
      const table = all.find(t => t.path === `${tree}/tables/${name}`);
      if (!table) throw new Error(`${stored.path} est chargé, mais sa table n’a pas été trouvée.`);
      toggle(table.path, true);
      const { error } = await read(table.path);
      if (error) throw new Error(error);
      query(tableName(table, all));
      setNotice(null);
    } catch (e) {
      onError((e as Error).message);
    }
  }

  const show = (line: number, column: number) => editor.current!.show(line, column);
  return (
    <>
      {createPortal(<>
        <button type="button" onClick={refresh}>Actualiser les tables</button>
        <button type="button" id="sql-upload" onClick={() => file.current!.click()}>Charger un fichier Parquet</button>
        <input ref={file} type="file" id="sql-file" accept=".parquet" hidden aria-label="Fichier Parquet" onChange={e => {
          const chosen = e.currentTarget.files?.[0];
          if (chosen) upload(chosen);
          e.currentTarget.value = "";
        }} />
      </>, actions)}
      <div className="sql-studio">
        <Tables list={list} details={details} opened={opened} onToggle={toggle} read={read}
          onColumn={name => editor.current!.insert(identifier(name))} onQuery={t => query(tableName(t, tables))} />
        <div>
          <Editor ref={editor} onRun={execute}
            names={{ tables, columns: async t => (await read(t.path)).value?.columns ?? [] }} />
          <div className="toolbar">
            <button type="button" id="sql-run" className="main" disabled={busy} onClick={execute}>Exécuter</button>
            <button type="button" id="sql-explain" disabled={busy} onClick={explain}>Expliquer</button>
            <label className="sql-joins">Jointures <select id="sql-joins" value={joins}
              onChange={e => setJoins(e.currentTarget.value as Joins)}>
              {Object.entries(CHOICES).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
            </select></label>
            <span className="note">Ctrl + Entrée pour exécuter. FROM accepte une table, "legio:/…" ou l’URL d’un fichier Parquet.</span>
          </div>
          <section id="sql-result" aria-label="Résultat">
            {!notice ? <Result run={run} onCancel={cancel} onShow={show} />
              : "loading" in notice ? <p role="status">Chargement de {notice.loading}…</p>
              : "plan" in notice ? <PlanSteps plan={notice.plan} />
              : <Problem message={notice.problem} onShow={show} />}
          </section>
        </div>
      </div>
    </>
  );
}
