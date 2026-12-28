// The demo prints a new port each time. Only insert a validated port into the shell snippets.
const port = document.getElementById("port");
const hint = document.getElementById("hint");
const snippets = document.querySelectorAll(".sample mark");
function validPort() {
  return /^[1-9][0-9]{0,4}$/.test(port.value) && Number(port.value) <= 65535;
}
function updatePort(requireValue = false) {
  const valid = validPort();
  const error = !valid && (requireValue || port.value !== "");
  port.setAttribute("aria-invalid", String(error));
  hint.classList.toggle("error", error);
  hint.textContent = error
    ? "Saisissez le port de la démo, entre 1 et 65535."
    : valid
      ? "Les quatre scripts utilisent ce port."
      : "Le port s’applique aux quatre exemples.";
  snippets.forEach((node) => {
    node.textContent = valid ? port.value : "PORT";
  });
}
port.addEventListener("input", () => updatePort());
window.addEventListener("pageshow", () => updatePort());

const languages = document.querySelector(".languages");
const buttons = languages.querySelectorAll("button");
function selectLanguage(id) {
  buttons.forEach((button) => {
    const target = button.getAttribute("aria-controls");
    const selected = id === target;
    document.getElementById(target).hidden = !selected;
    button.setAttribute("aria-pressed", String(selected));
  });
}
buttons.forEach((button) =>
  button.addEventListener("click", () => selectLanguage(button.getAttribute("aria-controls"))),
);
languages.hidden = false;
function followFragment() {
  const target = document.getElementById(location.hash.slice(1));
  if (target?.classList.contains("sample")) {
    selectLanguage(target.id);
    languages.scrollIntoView({ block: "center" });
  }
}
selectLanguage("java");
followFragment();
window.addEventListener("hashchange", followFragment);

document.querySelectorAll(".copy").forEach((button) => {
  button.hidden = false;
  const code = button.closest(".editor").querySelector("code");
  const label = button.querySelector("span");
  let reset;
  button.addEventListener("click", async () => {
    if (code.querySelector("mark")) {
      updatePort(true);
      if (!validPort()) {
        port.focus();
        port.scrollIntoView({ block: "center" });
        return;
      }
    }
    try {
      await navigator.clipboard.writeText(code.textContent);
      label.textContent = "Copié !";
    } catch {
      const selection = getSelection();
      selection.selectAllChildren(code);
      label.textContent = "Texte sélectionné";
    }
    clearTimeout(reset);
    reset = setTimeout(() => {
      label.textContent = "Copier";
    }, 2000);
  });
});
