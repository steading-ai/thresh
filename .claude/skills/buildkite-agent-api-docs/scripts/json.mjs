// Parse every ```json block. Usage: node json.mjs <specs-dir>
import { readFileSync, readdirSync } from "node:fs";
const D = process.argv[2]; let n = 0; const bad = [];
for (const f of readdirSync(D).filter(x => x.endsWith(".md"))) {
  const t = readFileSync(`${D}/${f}`, "utf8");
  for (const m of t.matchAll(/```json\n([\s\S]*?)```/g)) {
    n++;
    try { JSON.parse(m[1]); } catch (e) { bad.push(`${f}:${t.slice(0, m.index).split("\n").length + 1} ${e.message.slice(0, 80)}`); }
  }
}
console.log(`${n} json blocks, ${bad.length} invalid`); bad.forEach(b => console.log("  " + b));
process.exit(bad.length ? 1 : 0);
