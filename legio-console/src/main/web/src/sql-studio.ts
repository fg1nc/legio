import type { StudioHandle } from "./SqlStudio";

/** Shows SQL Studio in `root`, its buttons in `actions`. The rest is imported apart, so that Vite loads its style sheets. */
export async function mount(root: HTMLElement, actions: HTMLElement): Promise<StudioHandle> {
  return (await import("./render")).render(root, actions);
}
