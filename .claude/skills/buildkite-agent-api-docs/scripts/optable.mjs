// Emit the README endpoint table from docs/specs/coverage/*.yaml.
import yaml from "js-yaml";
import { readFileSync, readdirSync } from "node:fs";
const dir = `${process.argv[2]}/coverage`; // Usage: node optable.mjs <specs-dir>
const files = Object.fromEntries(readdirSync(`${dir}/..`).filter(f => /^0\d\d-.*\.md$/.test(f)).map(f => [`BK-AGENT-${f.slice(0, 3)}`, f]));
const anchor = id => id.toLowerCase().replace(/[^a-z0-9 _-]/g, "").replace(/ /g, "-");
console.log("| Operation | Kind | Method | Path | Credential | Spec | Status |");
console.log("|-----------|------|--------|------|------------|------|--------|");
for (const f of readdirSync(dir).filter(f => f.endsWith(".yaml")).sort()) {
  for (const e of yaml.load(readFileSync(`${dir}/${f}`, "utf8")) ?? []) {
    const file = files[e.spec];
    const cred = [].concat(e.credential).map(c => `\`${c}\``).join(", ");
    const path = String(e.path).replace(/\|/g, "\\|");
    console.log(`| [\`${e.id}\`](${file}#${anchor(e.id)}) | ${e.kind} | ${e.method} | \`${path}\` | ${cred} | [${e.spec.slice(-3)}](${file}) | ${e.status} |`);
  }
}
