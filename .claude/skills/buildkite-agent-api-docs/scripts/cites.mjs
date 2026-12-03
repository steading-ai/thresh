// Check every pinned citation: agent links use the baseline commit, name an existing file, stay in range,
// and a "Lx-Ly" link label matches its anchor; module links (roko, go-pipeline, connect-go, urfave/cli)
// resolve in the Go module cache; every cited file is in frontmatter `sources` and vice versa.
// Usage: node cites.mjs <specs-dir> <agent-checkout-at-baseline> [gomodcache]
import { readFileSync, readdirSync, existsSync } from "node:fs";
const [D, U, M = `${process.env.HOME}/go/pkg/mod`] = process.argv.slice(2);
const SHA = readFileSync(`${D}/CONVENTIONS.md`, "utf8").match(/\| Commit \| `([0-9a-f]{40})` \|/)[1];
const modmap = { "buildkite/roko": "github.com/buildkite/roko", "buildkite/go-pipeline": "github.com/buildkite/go-pipeline", "connectrpc/connect-go": "connectrpc.com/connect", "urfave/cli": "github.com/urfave/cli/v3" };
const nlines = p => { const l = readFileSync(p, "utf8").split("\n"); return l.length - (l.at(-1) === "" ? 1 : 0); };
let agent = 0, mods = 0; const bad = [];
for (const f of readdirSync(D).filter(x => x.endsWith(".md"))) {
  const t = readFileSync(`${D}/${f}`, "utf8"), at = i => t.slice(0, i).split("\n").length, cited = new Set();
  for (const m of t.matchAll(/\[([^\]]*)\]\(https:\/\/github\.com\/([^/]+\/[^/]+)\/blob\/([^)#\s]+?)(?:#L(\d+)(?:-L(\d+))?)?\)/g)) {
    const [, label, repo, rest, a, b0] = m, b = b0 ?? a;
    if (repo === "buildkite/docs") continue;
    let file, src;
    if (repo === "buildkite/agent") {
      agent++;
      const [sha, ...p] = rest.split("/"); src = p.join("/"); file = `${U}/${src}`;
      if (sha !== SHA) { bad.push(`${f}:${at(m.index)} not pinned to baseline: ${sha}`); continue; }
    } else if (modmap[repo]) {
      mods++;
      const mm = rest.match(/^(v[\d.]+)\/(.*)$/); if (!mm) { bad.push(`${f}:${at(m.index)} module link without version tag: ${rest}`); continue; }
      src = `${modmap[repo]}@${mm[1]}/${mm[2]}`; file = `${M}/${src}`;
    } else continue;
    cited.add(src);
    if (!existsSync(file)) { bad.push(`${f}:${at(m.index)} missing ${file}`); continue; }
    if (a) {
      const n = nlines(file);
      if (+a > +b || +b > n) bad.push(`${f}:${at(m.index)} ${src}#L${a}-L${b} beyond ${n} lines`);
      const lab = label.match(/L(\d+)(?:-L(\d+))?/);
      if (lab && (lab[1] !== a || (lab[2] ?? lab[1]) !== b)) bad.push(`${f}:${at(m.index)} label "${label}" != anchor L${a}-L${b}`);
    }
  }
  const fm = t.match(/^---\n([\s\S]*?)\n---/)?.[1];
  if (fm === undefined) continue; // CONVENTIONS.md and other documents without frontmatter
  const listed = new Set((fm.split(/^\s*sources:\s*$/m)[1]?.split(/^\S/m)[0] ?? "").split("\n").map(l => l.match(/^\s+-\s+(\S+)/)?.[1]).filter(s => s && !s.startsWith("docs:")));
  for (const c of cited) if (!listed.has(c)) bad.push(`${f}: cited but not in sources: ${c}`);
  for (const s of listed) if (!cited.has(s)) bad.push(`${f}: in sources but never cited: ${s}`);
}
console.log(`${agent} agent citations, ${mods} module citations, ${bad.length} problems`);
bad.forEach(b => console.log("  " + b));
process.exit(bad.length ? 1 : 0);
