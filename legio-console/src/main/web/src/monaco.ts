// Monaco with its French texts, its editor features and the SQL language only. The order counts: Monaco reads its
// environment and its texts as it loads.
import "./monaco-environment";
import "monaco-editor/nls/lang/fr";
import "monaco-editor/features/register.all";
import "monaco-editor/languages/definitions/sql/register";
import * as monaco from "monaco-editor/editor";

/** The colors of the page, in its current theme. */
function applyTheme() {
  const style = getComputedStyle(document.documentElement);
  const color = (key: string) => style.getPropertyValue("--" + key).trim();
  const rule = (token: string, key: string) => ({ token, foreground: color(key).slice(1) });
  monaco.editor.defineTheme("legio", {
    base: document.documentElement.dataset.theme === "dark" ? "vs-dark" : "vs",
    inherit: true,
    // With the language: the themes of Monaco color the texts and functions of SQL apart.
    rules: [rule("", "ink"), rule("keyword", "accent"), rule("operator.sql", "ink"), rule("string.sql", "ok"), rule("number", "warn"),
      rule("comment", "muted"), rule("predefined.sql", "m9")],
    colors: { "editor.background": color("panel"), "editor.foreground": color("ink"), "editorLineNumber.foreground": color("muted"),
      "editorCursor.foreground": color("ink"), "editorError.foreground": color("bad"), focusBorder: color("accent") },
  });
  monaco.editor.setTheme("legio");
}
applyTheme();
new MutationObserver(applyTheme).observe(document.documentElement, { attributeFilter: ["data-theme"] });
document.fonts.ready.then(() => monaco.editor.remeasureFonts());

export { monaco };
