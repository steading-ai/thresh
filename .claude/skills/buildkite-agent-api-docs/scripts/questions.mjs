// Every Q-nnn-nn listed in a spec's "## Open questions" section must be raised in its body, and vice versa.
// Usage: node questions.mjs <specs-dir>
import { readFileSync, readdirSync } from "node:fs";
const D = process.argv[2]; const bad = []; let total = 0;
for (const f of readdirSync(D).filter(f => /^0(0[1-9]|1[0-5])-.*\.md$/.test(f))) {
  const n = f.slice(0, 3), t = readFileSync(`${D}/${f}`, "utf8"), i = t.search(/^## Open questions\s*$/m);
  if (i < 0) { bad.push(`${f}: no Open questions section`); continue; }
  const ids = s => new Set(s.match(new RegExp(`Q-${n}-\\d{2}`, "g")) ?? []);
  const body = ids(t.slice(0, i)), listed = ids(t.slice(i));
  total += listed.size;
  for (const q of listed) if (!body.has(q) && !new RegExp(`\\*\\*${q}:?\\*\\*:? Closed`).test(t)) bad.push(`${f}: ${q} listed but not raised in body`);
  for (const q of body) if (!listed.has(q)) bad.push(`${f}: ${q} raised but not listed`);
}
console.log(`${total} questions, ${bad.length} problems`); bad.forEach(b => console.log("  " + b));
process.exit(bad.length ? 1 : 0);
