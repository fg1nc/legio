export const count = (n: number, one: string, many: string) => `${n.toLocaleString("fr-FR")} ${n > 1 ? many : one}`;

export const seconds = (millis: number) =>
  millis < 1000 ? millis + " ms" : (millis / 1000).toLocaleString("fr-FR", { maximumFractionDigits: 1 }) + " s";

/** The place an error message gives, if any. */
export function place(message: string) {
  const at = /line (\d+), column (\d+)/i.exec(message);
  return at && { line: Number(at[1]), column: Number(at[2]) };
}
