# Protocol compatibility

[`matrix.yaml`](matrix.yaml) says what Thresh does with every operation of the agent protocol, so no part of it is left out without a decision (R6 in `docs/requirements.md`). It has one entry per operation of [`docs/specs/coverage-manifest.yaml`](../specs/coverage-manifest.yaml), in the manifest's order. The `unit` specs in `internal/compat` fail when the two disagree, so an operation the manifest gains fails the build until the matrix answers it.

[`open-questions.md`](open-questions.md) classes every open question of [`docs/specs/016-open-questions.md`](../specs/016-open-questions.md) by what Thresh does about it and which node owns it, and [`decisions.md`](decisions.md) holds the decisions nodes write that no other document holds. The same `unit` specs check the triage against the index.

[`pipeline-features.md`](pipeline-features.md) lists the pipeline step attributes whose behaviour differs from Buildkite's, or that Thresh accepts without acting on.

## Fields

- `id`: the manifest's operation ID.
- `disposition`: one of the dispositions below.
- `milestone`: the milestone, M1 to M5, by which the disposition holds.
- `owner`: the alias of the node that implements the disposition and its tests.
- `reason`: why, for every disposition except `supported`, citing the `docs/specs/` file that describes the operation.
- `note`: anything a reader of a `supported` entry must know, such as a gap before its owner lands.
- `tests`: the specs that cover the entry, which its owner fills in.

## Dispositions

- `supported`: Thresh implements the operation as `docs/specs/` describes it.
- `excluded`: Thresh deliberately doesn't implement it, because its execution model makes it unnecessary (`docs/architecture.md` decision 1), and the edge refuses it in a documented way.
- `external`: the request goes to a service other than Thresh, such as S3 through URLs Thresh issues, or an OTLP collector an operator chooses.
- `experimental`: the operation sits behind an agent experiment, and Thresh supports it only partly or provisionally.
- `third-party`: the operation serves another product's integration with Buildkite. Thresh refuses it when the request reaches Thresh; some go to the other product's host and never do.
- `inapplicable`: a job can send it, but in the way Thresh runs agents it has no effect to give, so the edge accepts it and changes nothing.

## Adding tests

An owner lists each spec that covers its entry under `tests`, as `<spec file>: <spec description>`, for example `internal/edge/register_test.go: registers an agent with an acquisition token`. Every such spec carries the label `op:<id>` (`testsupport.Op`), so `ginkgo --label-filter='op:<id>'` runs exactly the entry's specs. A `supported` entry's tests show the operation working as `docs/specs/` describes it. A `supported` entry lists at least one conformance spec, in a file outside `test/e2e/`, and at least one end-to-end spec in `test/e2e/`, which runs the real pinned agent (R7); the check tells the two apart by that path alone, and an entry whose e2e spec reaches the operation some other way than the agent's own request says so in its `note`. An `excluded`, `third-party` or `inapplicable` entry whose request reaches Thresh has at least one test asserting the refusal or no-op its reason documents, so a later change can't start serving it unnoticed; an entry whose request goes to another host says so in its reason, and has no such test. An `external` entry's tests are the end-to-end tests its reason names. The completeness check (`internal/compat`) refuses an entry whose file doesn't exist, doesn't hold the description, or labels no spec with the operation.
