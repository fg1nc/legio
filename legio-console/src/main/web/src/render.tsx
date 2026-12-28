import { createRef } from "react";
import { flushSync } from "react-dom";
import { createRoot } from "react-dom/client";
import { SqlStudio, type StudioHandle } from "./SqlStudio";

export function render(root: HTMLElement, actions: HTMLElement): StudioHandle {
  const studio = createRef<StudioHandle>();
  // At once: the caller may open a query right after.
  flushSync(() => createRoot(root).render(<SqlStudio ref={studio} actions={actions} />));
  return studio.current!;
}
