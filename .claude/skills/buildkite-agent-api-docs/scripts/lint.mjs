// Parse every ```mermaid block in the given Markdown files with mermaid's own parser.
// Usage: node lint.mjs file.md [file.md ...]
import { JSDOM } from "jsdom";
import { readFileSync } from "node:fs";

const dom = new JSDOM("<!DOCTYPE html><body></body>", { pretendToBeVisual: true });
globalThis.window = dom.window;
globalThis.document = dom.window.document;
globalThis.DOMParser = dom.window.DOMParser;
globalThis.Element = dom.window.Element;
globalThis.HTMLElement = dom.window.HTMLElement;

const { default: mermaid } = await import("mermaid");
mermaid.initialize({ startOnLoad: false });

let failures = 0;
let total = 0;
for (const file of process.argv.slice(2)) {
  const lines = readFileSync(file, "utf8").split("\n");
  for (let i = 0; i < lines.length; i++) {
    if (lines[i].trim() !== "```mermaid") continue;
    const start = i + 1;
    const body = [];
    for (i = start; i < lines.length && lines[i].trim() !== "```"; i++) body.push(lines[i]);
    total++;
    try {
      await mermaid.parse(body.join("\n"));
    } catch (err) {
      failures++;
      const msg = String(err?.message ?? err).split("\n").slice(0, 4).join(" | ");
      console.log(`FAIL ${file}:${start + 1}: ${msg}`);
    }
  }
}
console.log(`${total - failures}/${total} mermaid blocks parse`);
process.exit(failures ? 1 : 0);
