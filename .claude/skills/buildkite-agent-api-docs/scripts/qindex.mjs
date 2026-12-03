// Usage: node qindex.mjs <specs-dir>. Emit a Markdown index of every Q-ID from each spec's Open questions section: ID link + first question sentence.
import { readFileSync, readdirSync } from "node:fs";
const dir = process.argv[2];
for (const f of readdirSync(dir).filter(f => /^0(0[1-9]|1[0-5])-.*\.md$/.test(f)).sort()) {
  const text = readFileSync(`${dir}/${f}`, "utf8");
  const title = text.match(/^title: (.*)$/m)[1];
  const sec = text.split(/^## Open questions\s*$/m)[1]?.split(/^## /m)[0] ?? "";
  const items = [...sec.matchAll(/^- \*\*(Q-\d{3}-\d{2})[.:]?\*\*[.:]?\s*(.*)$/gm)];
  console.log(`### ${f.slice(0, 3)} — [${title}](${f}#open-questions)\n`);
  for (const [, id, rest] of items) {
    const m = rest.match(/^.*?\?(?=\s|$)/);
    const q = (m ? m[0] : rest.split(/(?<=\.)\s/)[0]).trim();
    console.log(`- **${id}:** ${q}`);
  }
  console.log();
}
