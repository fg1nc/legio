export const count = (n: number, one: string, many: string) => `${n.toLocaleString("fr-FR")} ${n > 1 ? many : one}`;

export const seconds = (millis: number) =>
  millis < 1000 ? millis + " ms" : (millis / 1000).toLocaleString("fr-FR", { maximumFractionDigits: 1 }) + " s";

/** The place an error message gives, if any. */
export function place(message: string) {
  const at = /line (\d+), column (\d+)/i.exec(message);
  return at && { line: Number(at[1]), column: Number(at[2]) };
}

/** Keep Calcite's original coordinates for navigation and its full diagnostic in the details. */
export function sqlMessage(message: string) {
  const missing = /\b(Object|Column|Table) '([^']+)' not found/i.exec(message);
  if (missing) {
    const kind = missing[1].toLowerCase() === "column" ? "Colonne" : "Table";
    return `${kind} « ${missing[2]} » introuvable.`;
  }
  if (/^Not valid SQL:/i.test(message) || place(message)) return "Requête SQL invalide. Vérifiez la syntaxe et les noms utilisés.";
  return message;
}
