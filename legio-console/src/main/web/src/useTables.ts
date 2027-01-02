import { useCallback, useRef, useState } from "react";
import type { TableDetail, TableList } from "./types";

export type Detail = { value: TableDetail; error?: undefined } | { value?: undefined; error: string };

/** The tables of the cluster. The columns of one are read when they are first asked for, then kept until refresh(). */
export function useTables() {
  const [list, setList] = useState<{ value?: TableList; error?: string }>({});
  const [details, setDetails] = useState<ReadonlyMap<string, Detail>>(new Map());
  const reads = useRef(new Map<string, Promise<Detail>>());

  const read = useCallback((path: string) => {
    const known = reads.current.get(path);
    if (known) return known;
    const reading = api<TableDetail>(withToken("/api/sql/table", { path }))
      .then((value): Detail => ({ value }), (e: Error): Detail => ({ error: requestMessage(e) }));
    reads.current.set(path, reading);
    reading.then(detail => {
      // Unless a refresh has started another reading since.
      if ((reads.current.get(path) ?? reading) === reading) setDetails(all => new Map(all).set(path, detail));
    });
    return reading;
  }, []);

  /** The tables found, none after an error. */
  const refresh = useCallback(async () => {
    try {
      const value = await api<TableList>("/api/sql/tables");
      reads.current.clear();
      setDetails(new Map());
      setList({ value });
      return value.tables;
    } catch (e) {
      setList(old => ({ value: old.value, error: requestMessage(e) }));
      return [];
    }
  }, []);

  return { list, details, read, refresh };
}
