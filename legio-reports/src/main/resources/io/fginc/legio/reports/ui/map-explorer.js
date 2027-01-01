// Both applications keep their own authorization, key filtering, paging API and edit controls.
// JSON operations are strictly local to the page already returned by that API.
"use strict";
const mapJson = (() => {
  function parse(entry, quoted) {
    if (entry.encrypted || entry.truncated || entry.error || typeof entry.value !== "string"
        || entry.value.length > 65536) return;
    try {
      // The server describes string values as JSON literals. The shell already unquotes them.
      const value = JSON.parse(entry.value);
      const data = quoted && typeof value === "string" ? JSON.parse(value) : value;
      if (data && typeof data === "object") return data;
    } catch { /* ordinary text, corrupt or incomplete JSON stays readable */ }
  }

  // Bounded suggestions. Paths use a dot between fields and a numeric index for arrays.
  function fields(rows) {
    const paths = new Set();
    function visit(node, prefix, depth) {
      if (!node || typeof node !== "object" || depth > 8 || paths.size >= 120) return;
      for (const key of Object.keys(node)) {
        if (paths.size >= 120) return;
        if (!key || key.includes(".")) continue;
        const path = prefix ? prefix + "." + key : key;
        paths.add(path);
        visit(node[key], path, depth + 1);
      }
    }
    for (const row of rows) visit(row.json, "", 1);
    return [...paths].sort();
  }

  function field(node, path) {
    if (!path) return;
    for (const key of path.split(".")) {
      if (!node || typeof node !== "object" || !Object.hasOwn(node, key)) return;
      node = node[key];
    }
    return node;
  }

  function format(value, pretty = false) {
    if (value === undefined) return "—";
    if (typeof value !== "object" && !pretty) return String(value);
    try {
      // Limit indentation amplification on a very deep document. Keep the raw value below it.
      if (pretty) {
        const stack = [[value, 0]];
        while (stack.length) {
          const [node, depth] = stack.pop();
          if (!node || typeof node !== "object") continue;
          if (depth >= 32) return "Structure trop profonde";
          for (const item of Object.values(node)) stack.push([item, depth + 1]);
        }
      }
      return JSON.stringify(value, null, pretty ? 2 : 0);
    }
    catch { return "Structure trop profonde"; }
  }

  function select(rows, path, text, order) {
    const needle = text.toLowerCase();
    const result = rows.map(row => ({ ...row, value: field(row.json, path) }))
      .filter(row => !path || !needle || (row.value !== undefined && format(row.value).toLowerCase().includes(needle)));
    if (path && order) result.sort(({ value: a }, { value: b }) => {
      if (a === undefined || b === undefined) return Number(a === undefined) - Number(b === undefined);
      const cmp = typeof a === "number" && typeof b === "number" ? a - b :
        format(a).localeCompare(format(b), "fr", { numeric: true });
      return order === "desc" ? -cmp : cmp;
    });
    return result;
  }

  return { parse, fields, select, format };
})();

/**
 * The entries of a map: panel holds the table and its filters, detail the selected entry. Both stay
 * the same elements. choose(entry) is called on a click; quoted when values are JSON literals.
 */
function createMapExplorer(read, choose, quoted) {
  let page, error, rows = [], selected, timer, controller, closed = false, offset = 0, filter = "";
  const size = 50;
  const panel = h("div", { class: "map-entries" });
  const result = h("div");
  const detail = h("div", { class: "entry-detail" });
  const count = h("span", { class: "muted", role: "status" });
  const options = h("datalist", { id: "json-fields" });
  const keys = h("input", { type: "search", placeholder: "Filtrer les clés…", "aria-label": "Filtrer les clés",
    onkeydown: e => { if (e.key === "Enter") search(); } });
  const path = h("input", { type: "search", id: "json-path", list: "json-fields", placeholder: "ex. client.ville",
    maxlength: 256, "aria-label": "Champ JSON", oninput: display });
  const text = h("input", { type: "search", id: "json-filter", placeholder: "Contient…",
    "aria-label": "Filtrer le champ JSON", oninput: display });
  const order = h("select", { id: "json-order", "aria-label": "Trier le champ JSON", onchange: display },
    h("option", { value: "" }, "Ordre des clés"), h("option", { value: "asc" }, "Champ croissant"),
    h("option", { value: "desc" }, "Champ décroissant"));
  const follow = h("input", { type: "checkbox", id: "follow-page", onchange: () => {
    if (follow.checked) load(true);
    else { clearTimeout(timer); controller?.abort(); }
  } });
  const previous = h("button", { type: "button", onclick: () => move(Math.max(0, offset - size)) }, "Précédent");
  const next = h("button", { type: "button", onclick: () => move(offset + size) }, "Suivant");
  const json = h("div", { class: "toolbar", hidden: true }, path, options, text, order,
    h("span", { class: "note" }, "Sur la page affichée uniquement."));
  const more = h("button", { type: "button", id: "json-toggle", class: "link", onclick: () => {
    json.hidden = !json.hidden;
    more.textContent = json.hidden ? "Filtrer sur un champ JSON" : "Retirer le filtre JSON";
    if (json.hidden) { path.value = text.value = order.value = ""; display(); }
    else path.focus();
  } }, "Filtrer sur un champ JSON");
  panel.append(h("div", { class: "toolbar" }, keys, h("button", { type: "button", onclick: search }, "Filtrer"), more,
      h("span", { class: "grow" }), h("label", { class: "check" }, follow, "Suivre en direct")),
    json, result, h("div", { class: "toolbar pager" }, count, h("span", { class: "grow" }), previous, next));

  function search() { filter = keys.value; move(0); }
  function move(to) {
    offset = to;
    selected = null;
    rows = [];
    page = null;
    error = null;
    display();
    load();
  }

  function display() {
    const field = path.value.trim();
    text.disabled = order.disabled = !field;
    const visible = mapJson.select(rows, field, text.value, order.value);
    const end = offset + rows.length;
    follow.disabled = !page && !follow.checked;
    previous.disabled = !offset;
    next.disabled = !page || (page.matched != null ? end >= page.matched :
      page.next === undefined ? rows.length < size : page.next === null);
    count.textContent = !page || !rows.length ? "" : num(offset + 1) + " à " + num(end) +
      (page.matched != null ? " sur " + num(page.matched) : ", total inconnu") +
      (visible.length < rows.length ? " · " + num(visible.length) + " visibles" : "");
    if (error || !visible.length) {
      detail.replaceChildren();
      result.replaceChildren(h("div", { class: "empty" + (error ? " error" : "") },
        error || (!page ? "Chargement…" : rows.length ? "Aucun champ ne correspond" :
          !filter && !offset ? "Map vide" : "Aucune clé ne correspond")));
      return;
    }
    function pick(row) {
      selected = row;
      display();
      choose(row.entry);
    }
    const cells = visible.map(row => {
      const x = row.entry;
      const label = x.encrypted ? "chiffré" : x.error ? "illisible · " + x.error : x.value;
      return h("tr", { class: "go" + (selected?.entry === x ? " selected" : ""),
        title: "Voir le détail", tabindex: "0",
        onclick: () => pick(row), onkeydown: e => { if (e.key === "Enter") pick(row); } },
        h("td", { class: "value-cell", title: x.key }, x.key),
        field && h("td", { class: "value-cell json-value" }, mapJson.format(row.value)),
        h("td", { class: "value-cell" }, row.change && h("span", { class: "badge ok" }, row.change), label),
        quoted && h("td", { class: "num muted" }, bytes(x.keyBytes + x.valueBytes)));
    });
    const children = [dataTable(["Clé", ...(field ? [field] : []), "Valeur", ...(quoted ? [">Taille"] : [])], cells)];
    if (page.encrypted) children.unshift(h("div", { class: "notice" },
      "Map chiffrée côté client. Les valeurs sont illisibles sur ce nœud. Les clés peuvent être des empreintes HMAC."));
    const refocus = heldFocus(result);
    result.replaceChildren(...children);
    refocus();
    if (!selected || !visible.some(row => row.entry === selected.entry)) { detail.replaceChildren(); return; }
    const x = selected.entry;
    detail.replaceChildren(h("p", { class: "muted" }, "Clé ", h("b", { class: "mono" }, x.key),
      quoted && " · clé " + bytes(x.keyBytes) + ", valeur " + bytes(x.valueBytes)),
      ...(selected.json ? [h("pre", { class: "json-detail" }, mapJson.format(selected.json, true))] : []),
      h("details", { open: !selected.json }, h("summary", {}, x.truncated ? "Aperçu tronqué" : "Valeur brute"),
        h("pre", {}, x.encrypted ? "chiffré" : x.error || x.value)));
  }

  function schedule() {
    if (!closed && follow.checked) timer = setTimeout(() => load(true), 2000);
  }

  async function load(automatic = false) {
    clearTimeout(timer);
    if (closed) return;
    if (automatic && (!state.live || state.quit || document.hidden)) { schedule(); return; }
    controller?.abort();
    const request = new AbortController();
    controller = request;
    try {
      const data = await read(offset, size, filter, request.signal);
      if (request.signal.aborted || closed) return;
      const before = new Map(rows.map(row => [row.entry.key, row.entry.value]));
      const updated = data.entries.map(entry => {
        const change = !automatic || !page ? "" : !before.has(entry.key) ? "Arrivée" :
          before.get(entry.key) !== entry.value ? "Modifiée" : "";
        return { entry, json: mapJson.parse(entry, quoted), change };
      });
      const matches = updated.filter(row => row.entry.key === selected?.entry.key);
      selected = matches.length === 1 ? matches[0] : null;
      rows = updated;
      page = data;
      error = null;
      options.replaceChildren(...mapJson.fields(rows).map(value => h("option", { value })));
    } catch (failure) {
      if (request.signal.aborted || closed) return;
      page = selected = null;
      rows = [];
      options.replaceChildren();
      error = failure.message || "Lecture impossible";
      follow.checked = false;
    }
    display();
    schedule();
  }

  function close() { closed = true; clearTimeout(timer); controller?.abort(); }
  display();
  return { panel, detail, load, close, unselect: () => { selected = null; display(); }, reset: () => {
    follow.checked = false;
    rows = [];
    offset = 0;
    selected = page = error = null;
    options.replaceChildren();
    display();
  } };
}
