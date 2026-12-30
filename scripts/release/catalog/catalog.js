"use strict";

const $ = id => document.getElementById(id);
const { modules, groups } = JSON.parse($("catalog").textContent);
const registry = "https://maven.getlegio.dev";
const repo = "https://github.com/fg1nc/legio";
const mobile = matchMedia("(max-width: 985px)");
const names = Object.keys(modules);
const categories = {};
const descriptions = {};
for (const [group, entries] of Object.entries(groups)) {
  for (const [id, description] of Object.entries(entries)) {
    categories[id] = group;
    descriptions[id] = description;
  }
}
for (const id of names) {
  if (!categories[id]) (groups["Autres modules"] ??= {})[id] = "";
}
const defaultModule = modules["legio-nuntius"] ? "legio-nuntius" : names[0];
let current, version, format = 0;

function element(tag, text = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  return node;
}

function link(text, href) {
  const node = element("a", text);
  node.href = href;
  return node;
}

function theme(dark) {
  document.documentElement.classList.toggle("dark", dark);
  const title = dark ? "Mode clair" : "Mode sombre";
  $("theme").title = title;
  $("theme").setAttribute("aria-label", title);
}
let saved;
try { saved = localStorage.getItem("legio-theme"); } catch { /* Storage is optional. */ }
theme(saved ? saved === "dark" : matchMedia("(prefers-color-scheme: dark)").matches);
$("theme").onclick = () => {
  const dark = !document.documentElement.classList.contains("dark");
  theme(dark);
  try { localStorage.setItem("legio-theme", dark ? "dark" : "light"); } catch { /* Session only. */ }
};

function drawer(open) {
  document.body.classList.toggle("open", open);
  $("menu").setAttribute("aria-expanded", open);
  $("overlay").hidden = !open;
  $("main").inert = open;
  if (open) $("search").focus();
}
$("menu").onclick = () => drawer($("overlay").hidden);
$("overlay").onclick = () => drawer(false);
mobile.onchange = () => drawer(false);
document.addEventListener("keydown", event => {
  if (event.key === "Escape" && mobile.matches) {
    drawer(false);
    $("menu").focus();
  }
  if (event.key === "/" && event.target !== $("search") && !event.ctrlKey && !event.metaKey) {
    event.preventDefault();
    if (mobile.matches) drawer(true);
    $("search").select();
  }
});

const normalize = s => s.toLowerCase().normalize("NFD").replace(/\p{M}/gu, "");
function navigation() {
  const filter = normalize($("search").value.trim());
  $("groups").replaceChildren();
  let total = 0;
  for (const [group, entries] of Object.entries(groups)) {
    const matches = Object.keys(entries).filter(id =>
      modules[id] && normalize([id, entries[id], group].join(" ")).includes(filter));
    if (!matches.length) continue;
    const section = element("details");
    section.open = true;
    section.append(element("summary", group));
    for (const id of matches) {
      const row = link(id, "#" + id);
      row.dataset.id = id;
      row.onclick = () => drawer(false);
      section.append(row);
    }
    $("groups").append(section);
    total += matches.length;
  }
  $("count").textContent = total;
  if (!total) $("groups").append(element("p", "Aucun module trouvé."));
  highlight();
}
function highlight() {
  for (const row of $("groups").querySelectorAll("a")) {
    if (row.dataset.id === current) {
      row.setAttribute("aria-current", "page");
      row.parentElement.open = true;
    } else row.removeAttribute("aria-current");
  }
}
$("search").oninput = navigation;

function configuration() {
  const g = "io.fginc.legio";
  const gav = g + ":" + current + ":" + version;
  if (format === 2) return [
    "<repositories>", "  <repository>", "    <id>legio-community</id>",
    "    <url>" + registry + "</url>", "    <snapshots><enabled>false</enabled></snapshots>",
    "  </repository>", "</repositories>", "",
    "<dependencies>", "  <dependency>", "    <groupId>" + g + "</groupId>",
    "    <artifactId>" + current + "</artifactId>", "    <version>" + version + "</version>",
    "  </dependency>", "</dependencies>"
  ].join("\n");
  const dependency = format === 0 ? 'implementation("' + gav + '")' : "implementation '" + gav + "'";
  return [
    "repositories {", "  mavenCentral()", "  exclusiveContent {",
    "    forRepository {", '      maven { url = uri("' + registry + '") }', "    }",
    '    filter { includeGroup("' + g + '") }',
    "  }", "}", "", "dependencies {", "  " + dependency, "}"
  ].join("\n");
}

const tabs = document.querySelectorAll(".tabs button");
let copyTimer;
function sample() {
  tabs.forEach((tab, i) => tab.setAttribute("aria-pressed", i === format));
  $("file").textContent = ["build.gradle.kts", "build.gradle", "pom.xml"][format];
  $("clipboard").lastElementChild.textContent = "Copier";
  const code = $("snippet");
  code.replaceChildren();
  for (const part of configuration().split(/("[^"]*"|'[^']*'|<\/?[\w-]+>|\b[a-zA-Z]+(?=[( {]))/g)) {
    if (/^["']/.test(part)) code.append(element("span", part));
    else if (/^(<|[a-zA-Z]+$)/.test(part)) code.append(element("b", part));
    else code.append(part);
  }
}
tabs.forEach((tab, i) => tab.onclick = () => { format = i; sample(); });
$("clipboard").onclick = async () => {
  const label = $("clipboard").lastElementChild;
  try {
    await navigator.clipboard.writeText(configuration());
    label.textContent = "Copié !";
  } catch {
    window.getSelection().selectAllChildren($("snippet"));
    label.textContent = "Texte sélectionné";
  }
  clearTimeout(copyTimer);
  copyTimer = setTimeout(() => label.textContent = "Copier", 2500);
};

function downloads(entry) {
  const folder = registry + "/io/fginc/legio/" + current + "/";
  const base = folder + version + "/" + current + "-" + version;
  $("metadata").href = folder + "maven-metadata.xml";
  const target = $("downloads");
  target.replaceChildren();
  const labels = {".jar":"JAR", "-sources.jar":"Sources", "-javadoc.jar":"Javadoc",
                  "-test-fixtures.jar":"Tests", ".pom":"POM", ".module":"Métadonnées Gradle",
                  ".jar.sha256":"SHA-256 du JAR"};
  for (const [ext, title] of Object.entries(labels)) {
    const size = entry.jars[ext];
    if (ext.endsWith(".jar") && !size) continue;
    const row = link(title, base + ext);
    row.prepend($("down-icon").content.cloneNode(true));
    if (ext === ".jar") row.className = "primary";
    if (size) {
      const unit = size >= 1000000 ? 1000000 : 1000;
      row.append(element("small", (size / unit).toLocaleString("fr-FR", { maximumFractionDigits: 1 })
        + (unit === 1000 ? " ko" : " Mo")));
    }
    target.append(row);
  }
}

// Expand each Legio module once. Third-party leaves link only through the published metadata.
function dependencies() {
  const seen = new Set();
  function tree(id) {
    const node = element("ul");
    for (const dep of modules[id][version].deps) {
      const item = element("li");
      if (dep.includes(":")) item.textContent = dep;
      else {
        item.append(link(dep, "#" + dep + "/" + version), element("small", version));
        if (!seen.has(dep) && modules[dep][version].deps.length) {
          seen.add(dep);
          item.append(tree(dep));
        }
      }
      node.append(item);
    }
    return node;
  }
  const box = $("dependencies");
  box.replaceChildren();
  if (!modules[current][version].deps.length) {
    box.append("Aucune dépendance d’exécution déclarée.");
    return;
  }
  box.append(element("strong", current), tree(current));
}

function show() {
  const [id, requested] = location.hash.slice(1).split("/");
  current = names.includes(id) ? id : defaultModule;
  const versions = Object.keys(modules[current]);
  version = versions.includes(requested) ? requested : versions.find(v => !v.includes("-RC")) || versions[0];
  const entry = modules[current][version];
  $("versions").replaceChildren(...versions.map(v => new Option(v, v)));
  $("versions").value = version;
  $("category").textContent = categories[current] || "Autres modules";
  $("name").textContent = current;
  document.title = current + " " + version + " · Legio Maven";
  $("jdk").textContent = "Java " + entry.java + "+";
  $("published").textContent = "Publié sur R2 le " + new Date(entry.date).toLocaleDateString("fr-FR",
    {day:"numeric", month:"long", year:"numeric", timeZone:"UTC"});
  $("description").textContent = descriptions[current] || "Module de Legio Community.";
  $("notes").href = repo + "/releases/tag/v" + version;
  $("source").href = repo + "/tree/v" + version + "/" + (current === "legio" ? "legio-core" : current);
  sample();
  downloads(entry);
  dependencies();
  highlight();
  window.scrollTo(0, 0);
}
$("versions").onchange = e => location.hash = current + "/" + e.target.value;
window.onhashchange = show;
navigation();
show();
