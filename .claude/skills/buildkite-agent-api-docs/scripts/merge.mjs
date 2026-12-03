// Build coverage-manifest.yaml from coverage/*.yaml fragments and validate them.
// Usage: node merge.mjs <specs-dir>   (baseline commit and version are read from CONVENTIONS.md)
import yaml from "js-yaml";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
const dir = process.argv[2];
const conv = readFileSync(`${dir}/CONVENTIONS.md`, "utf8");
const commit = conv.match(/\| Commit \| `([0-9a-f]{40})` \|/)[1];
const version = conv.match(/\| Version \| `([^`]+)`/)[1];
const vocab = new Set(["registration-token", "agent-access-token", "job-access-token", "none", "external"]);
const ops = [], ids = new Set(), problems = [];
for (const f of readdirSync(`${dir}/coverage`).filter(f => f.endsWith(".yaml")).sort()) {
  for (const e of yaml.load(readFileSync(`${dir}/coverage/${f}`, "utf8")) ?? []) {
    if (ids.has(e.id)) problems.push(`duplicate id ${e.id}`);
    ids.add(e.id);
    for (const c of [].concat(e.credential)) if (!vocab.has(c)) problems.push(`${e.id}: credential ${c}`);
    for (const k of ["id", "spec", "kind", "method", "path", "credential", "client", "call_sites", "tests", "gates", "status"]) if (!(k in e)) problems.push(`${e.id}: missing ${k}`);
    if (!["verified", "partial", "unverified"].includes(e.status)) problems.push(`${e.id}: status ${e.status}`);
    if (!["http", "grpc", "external-http"].includes(e.kind)) problems.push(`${e.id}: kind ${e.kind}`);
    ops.push(e);
  }
}
const header = `# Coverage manifest for the Buildkite agent control-plane protocol specifications.
# Built from docs/specs/coverage/*.yaml, one fragment per specification, concatenated in specification order. Edit the fragment, then rebuild this file.
# Schema and credential vocabulary: CONVENTIONS.md. Upstream baseline: buildkite/agent ${commit} (${version}).
`;
writeFileSync(`${dir}/coverage-manifest.yaml`, header + yaml.dump({ baseline: { repository: "https://github.com/buildkite/agent", commit, version }, operations: ops }, { lineWidth: -1, noRefs: true }));
const counts = {};
ops.forEach(o => (counts[o.status] = (counts[o.status] || 0) + 1));
console.log(`${ops.length} operations ${JSON.stringify(counts)}; ${problems.length} problems`);
problems.forEach(p => console.log("  " + p));
process.exit(problems.length ? 1 : 0);
