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
      label.textContent = "Copié !";
    } catch {
      getSelection().selectAllChildren(code);
      label.textContent = "Texte sélectionné";
    }
    clearTimeout(reset);
    reset = setTimeout(() => {
      label.textContent = "Copier";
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
showFile("fichier-java");
