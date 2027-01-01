// The page "À propos" of both web consoles: the edition, its version and where it runs. An installed view that names an
// edition (see about() in docs/guides/observatory-views.md) replaces the name, the version and the picture.
"use strict";

const aboutPage = (() => {
  const PATH = "/api/observatory/about";
  let build, asking = false, next = 0, timer, drawn, element;

  /** The build and its runtime never change while the host runs: read once. After a failure, asked again every ten seconds. */
  async function load(request) {
    if (build?.java || asking || Date.now() < next) return;
    asking = true;
    next = Date.now() + 10000;
    try { build = await request(PATH); } catch { build = {}; }
    asking = false;
    if (route().view === "about") render();
  }

  const day = time => time && new Date(time).toLocaleDateString("fr-FR", { dateStyle: "long" });

  /** The lines of the page as [label, value], those without a value left out. */
  function lines(info, edition) {
    const members = info && info.members.filter(m => m.state === "ALIVE" || m.state === "SUSPECT").length;
    const java = build?.java && "Java " + build.java + (build.vendor ? " (" + build.vendor + ")" : "");
    return [
      ["Construit sur", edition && info && "Legio Community " + info.version],
      ["Date", day(edition ? edition.built : build?.built)],
      ["Exécution", java && (build.nativeExecutable ? "Exécutable natif, " : "JVM, ") + java],
      ["Système", build?.system],
      ["Cluster", info && info.cluster + ", " + num(members) + (members > 1 ? " membres" : " membre")],
      ...(edition ? edition.facts : [["Licence", "Apache 2.0"]]),
    ].filter(([, value]) => value);
  }

  async function copy(event, text) {
    const button = event.currentTarget;
    try { await navigator.clipboard.writeText(text); button.textContent = "Copié"; }
    catch { button.textContent = "Copie refusée"; }
  }

  /** The same element as long as its content is the same: a selection or the focus is not lost at each refresh. */
  function view(request) {
    load(request);
    // An installed view learns its facts on its own: ask it again while the page is shown.
    clearTimeout(timer);
    timer = setTimeout(() => { if (route().view === "about" && !state.quit) render(); }, 2000);
    const info = state.info, edition = installedViews.edition();
    const ready = !!(installedViews.settled() && info && build);
    const name = edition?.name ?? "Legio Community", version = edition?.version ?? info?.version;
    const facts = ready ? lines(info, edition) : [], links = edition ? edition.links : build?.links ?? [];
    const key = JSON.stringify([ready, name, version, edition?.image, facts, links]);
    if (key === drawn) return element;
    drawn = key;
    // Drawn once the edition is known, so that the page of one edition never shows the picture of the other first.
    if (!ready) return element = h("div", { class: "page about" }, h("h1", {}, "À propos"), h("div", { class: "empty" }, "Chargement…"));
    const text = [name + " " + version, ...facts.map(([label, value]) => label + " : " + value)].join("\n");
    return element = h("div", { class: "page about" },
      h("img", { src: edition?.image ?? "/ui/legionnaire.png", width: 1856, height: 736,
        alt: "Mosaïque : un légionnaire avec son bouclier et sa lance, à côté du nom Legio" }),
      h("header", {}, h("h1", {}, name), h("span", { class: "mono" }, version), h("em", {}, "Divide et impera")),
      h("dl", {}, facts.map(([label, value]) => h("div", {}, h("dt", {}, label), h("dd", {}, value)))),
      h("footer", {},
        navigator.clipboard && h("button", { type: "button", id: "copy-about", class: "main", onclick: e => copy(e, text) },
          "Copier ces informations"),
        links.map(([label, href]) => h("a", href.startsWith("#") ? { href } : { href, target: "_blank", rel: "noopener" }, label))));
  }

  return { view };
})();
