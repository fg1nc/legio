import { useCallback, useEffect, useRef, useState } from "react";
import { post } from "./post";
import type { Joins, Run } from "./types";

/**
 * The query of the session, read again until it ends. A page opened again finds its query here, and never starts it twice.
 *
 * @param onError told why a call failed; always the same function
 */
export function useRun(onError: (message: string) => void) {
  const [run, setRun] = useState<Run>({ state: "none" });
  const failures = useRef(0);

  useEffect(() => {
    api<Run>("/api/sql/run").then(last => setRun(now => now.state === "none" ? last : now), () => {});
  }, []);

  useEffect(() => {
    if (run.state !== "running" || !run.id) return;
    let current = true;
    const timer = setTimeout(async () => {
      let next: Run;
      try {
        next = await api<Run>("/api/sql/run");
        failures.current = 0;
      } catch (e) {
        if (!current) return;
        const { expired, message } = e as Error & { expired?: boolean };
        const lost = expired || ++failures.current === 5;
        if (lost) onError(expired ? message : "La console ne répond plus : " + message);
        next = lost ? { state: "none" } : { ...run };
      }
      if (current) setRun(next);
    }, 300);
    return () => {
      current = false;
      clearTimeout(timer);
    };
  }, [run, onError]);

  const start = useCallback(async (sql: string, joins: Joins) => {
    failures.current = 0;
    setRun({ state: "running", millis: 0 });
    try {
      setRun(await post<Run>("/api/sql/run", { sql, joins }));
    } catch (e) {
      setRun({ state: "none" });
      onError((e as Error).message);
    }
  }, [onError]);

  const cancel = useCallback(async (id: string) => {
    try {
      setRun(await post<Run>("/api/sql/cancel", { id }));
    } catch (e) {
      onError((e as Error).message);
    }
  }, [onError]);

  return { run, start, cancel };
}
