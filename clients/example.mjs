// Node.js 20+. No dependencies.
import { randomUUID } from "node:crypto";

async function entry(method, name, key, body) {
    const base = process.env.LEGIO_URL || "http://127.0.0.1:8080";
    const path = `/v1/maps/${encodeURIComponent(name)}/entries/${encodeURIComponent(key)}`;
    const headers = { "Content-Type": "text/plain; charset=utf-8" };
    const token = process.env.LEGIO_HTTP_TOKEN;
    if (token) headers.Authorization = "Bearer " + token;
    const response = await fetch(new URL(path, base), {
        method, headers, body, redirect: "error", signal: AbortSignal.timeout(15000)
    });
    if (response.status !== 200 && !(method === "PUT" && response.status === 201)) {
        throw new Error(`${method} returned HTTP ${response.status}`);
    }
    // Preserve even a leading U+FEFF.
    return new TextDecoder("utf-8", { ignoreBOM: true, fatal: true }).decode(await response.arrayBuffer());
}

const key = "été + /?" + randomUUID();
const value = "Paris\n";
await entry("PUT", "cities", key, value);
if (await entry("GET", "cities", key) !== value) throw new Error("Incorrect value");
await entry("DELETE", "cities", key);
console.log("Legio v1 OK");
