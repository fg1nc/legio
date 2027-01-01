// Labels written by this script, in the language of the page.
const labels =
  document.documentElement.lang === "fr"
    ? { copy: "Copier", copied: "Copié !", selected: "Texte sélectionné" }
    : { copy: "Copy", copied: "Copied!", selected: "Text selected" };

// Copy buttons: a terminal block gives its commands only, without the prompt or the expected output.
document.querySelectorAll(".copy").forEach((button) => {
  button.hidden = false;
  const code = button.closest(".editor").querySelector("code");
  const label = button.querySelector("span");
  let reset;
  button.addEventListener("click", async () => {
    const commands = code.querySelectorAll(".cmd");
    const text = commands.length
      ? Array.from(commands, (line) => line.textContent).join("\n")
      : code.textContent;
    try {
      await navigator.clipboard.writeText(text);
      label.textContent = labels.copied;
    } catch {
      getSelection().selectAllChildren(code);
      label.textContent = labels.selected;
    }
    clearTimeout(reset);
    reset = setTimeout(() => {
      label.textContent = labels.copy;
    }, 2000);
  });
});

// File tabs of the Java example. Without this script the three files are shown one under the other.
const tabs = document.querySelector(".tabs");
const buttons = tabs.querySelectorAll("button");
function showFile(id) {
  buttons.forEach((button) => {
    const target = button.getAttribute("aria-controls");
    document.getElementById(target).hidden = target !== id;
    button.setAttribute("aria-pressed", String(target === id));
  });
}
buttons.forEach((button) =>
  button.addEventListener("click", () => showFile(button.getAttribute("aria-controls"))),
);
tabs.hidden = false;
showFile(buttons[0].getAttribute("aria-controls"));
