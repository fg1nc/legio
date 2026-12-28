import { createRoot } from "react-dom/client";
import { JobsScreen, type Host } from "./JobsScreen";

/** Shows the jobs, schedules and services of the cluster in `root`. */
export function mount(root: HTMLElement, host: Host) {
  createRoot(root).render(<JobsScreen host={host} />);
}
