import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const ui = name => readFileSync(new URL("../../main/resources/io/fginc/legio/reports/ui/" + name, import.meta.url), "utf8");

test("request errors distinguish the connection, a timeout, a refusal and a server failure", () => {
  const reason = vm.runInNewContext(ui("common.js") + "\nrequestMessage;");
  assert.equal(reason(new TypeError("Failed to fetch")), "Nœud injoignable. Vérifiez la connexion.");
  for (const error of [{ name: "TimeoutError" }, { status: 408 }, { status: 504 }])
    assert.equal(reason(error), "Délai de réponse dépassé.");
  for (const error of [{ status: 401 }, { status: 403 }, { code: 4 }])
    assert.equal(reason(error), "Accès refusé. Vérifiez vos droits.");
  assert.equal(reason({ status: 401, expired: true, message: "Session expirée" }), "Session expirée");
  assert.equal(reason({ status: 500, message: "Internal Server Error" }), "Erreur du serveur (HTTP 500).");
  assert.equal(reason(new SyntaxError("Bad JSON")), "Réponse illisible du serveur.");
});

test("durations carry rounded seconds across each boundary and keep small units", () => {
  const duration = vm.runInNewContext(ui("common.js") + "\nduration;");
  assert.equal(duration(0, 250), "250 ms");
  assert.equal(duration(0, 1250), "1,3 s");
  assert.equal(duration(0, 59999), "1 min");
  assert.equal(duration(0, 119600), "2 min");
  assert.equal(duration(0, 3599600), "1 h");
  assert.equal(duration(0, 3 * 3600000), "3 h");
  assert.equal(duration(0, 86399999), "1 j");
  assert.equal(duration(0, 10 * 86400000), "10 j");
  assert.equal(duration(5000, 93789000), "1 j 2 h 3 min 4 s");
});

// WCAG relative luminance of an opaque sRGB color, including the contrast calculation's 0.05 offset.
function luminance(hex) {
  const [r, g, b] = hex.match(/../g).map(pair => {
    const n = parseInt(pair, 16) / 255;
    return n <= 0.04045 ? n / 12.92 : ((n + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b + 0.05;
}

test("member colors, partition numbers and muted labels meet contrast thresholds in both modes", () => {
  const modes = ui("themes/neutre/theme.css").split(":root").slice(1);
  assert.equal(modes.length, 2);
  for (const mode of modes) {
    const colors = Object.fromEntries([...mode.matchAll(/--([\w-]+):\s*#([\da-f]{6});/gi)]
      .map(([, key, hex]) => [key, luminance(hex)]));
    function contrast(a, b, minimum) {
      const ratio = Math.max(colors[a], colors[b]) / Math.min(colors[a], colors[b]);
      assert.ok(ratio >= minimum, a + " on " + b + ": " + ratio);
    }
    for (let i = 1; i <= 12; i++) {
      contrast("m" + i, "panel", 3);
      contrast("m" + i + "-ink", "m" + i, 4.5);
    }
    contrast("muted", "panel", 4.5);
    contrast("muted", "tint", 4.5);
  }
});
