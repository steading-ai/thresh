// Usage: node links.mjs <specs-dir>. Check every relative .md link and in-page anchor in docs/specs resolves (GitHub slug rules).
import { readFileSync, readdirSync, existsSync } from "node:fs";
const dir = process.argv[2];
const slug = h => h.trim().toLowerCase().replace(/<[^>]+>/g, "").replace(/[^\p{L}\p{N} _-]/gu, "").replace(/ /g, "-");
const anchors = {};
for (const f of readdirSync(dir).filter(f => f.endsWith(".md"))) {
  const seen = {}, set = new Set();
  let fence = false;
  for (const line of readFileSync(`${dir}/${f}`, "utf8").split("\n")) {
    if (/^```/.test(line)) fence = !fence;
    if (fence) continue;
    const m = line.match(/^#{1,6} (.*)$/);
    if (m) { let s = slug(m[1]); if (seen[s] !== undefined) { seen[s]++; s = `${s}-${seen[s]}`; } else seen[s] = 0; set.add(s); }
    for (const a of line.matchAll(/<a id="([^"]+)"/g)) set.add(a[1]);
  }
  anchors[f] = set;
}
let bad = 0, n = 0;
for (const f of Object.keys(anchors)) {
  const text = readFileSync(`${dir}/${f}`, "utf8").replace(/```[\s\S]*?```/g, "");
  for (const [, target] of text.matchAll(/\]\(([^)\s]+)\)/g)) {
    if (/^[a-z]+:/.test(target)) continue;
    const [file, frag] = target.split("#");
    const tf = file === "" ? f : file;
    if (!tf.endsWith(".md")) { if (!existsSync(`${dir}/${tf}`)) { bad++; console.log(`${f}: missing ${target}`); } continue; }
    n++;
    if (!anchors[tf]) { bad++; console.log(`${f}: missing file ${target}`); continue; }
    if (frag && !anchors[tf].has(frag)) { bad++; console.log(`${f}: bad anchor ${target}`); }
  }
}
console.log(`${n} md links checked, ${bad} problems`);
