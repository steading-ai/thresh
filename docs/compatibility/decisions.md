# Protocol decisions

Where [`open-questions.md`](open-questions.md) classes a question `decided` and no ADR or other document already decides it, the owning node writes the decision here, under a heading that is the question's ID, such as `## Q-011-06`. The section states the semantics Thresh gives the operation and names the spec that tests them. Headings follow the index's order.

## Q-011-01

A meta-data write is refused with `422` when any key or value breaks one of these limits (`internal/domain/metadata`):

- a key or value that is empty or only whitespace, which the agent's own commands already refuse;
- a key longer than 1,019 bytes, which is what DynamoDB's 1,024-byte sort key leaves after the entry's `META#` prefix;
- a value longer than 102,400 bytes, the 100 KB per value that Buildkite documents;
- a key that starts with `buildkite:`, which Buildkite reserves for values it provides, except `buildkite:git:commit`, which the agent's checkout writes so that commit information reaches the server.

A key is otherwise free-form. A value is stored byte for byte, trailing newlines included, and a write replaces any value the key had. `meta-data set` stops at the `422`; `meta-data set-batch` retries it (Q-011-02). Specs: `internal/domain/metadata/metadata_test.go` "refuses a write that breaks a limit" and `internal/edge/metadata/metadata_test.go` "refuses a write over a limit with 422".

## Q-011-02

`metadata.set_batch` takes from 1 to 100 items whose keys and values come to at most 3 MiB in all, and writes them in one DynamoDB transaction, so a batch is applied entirely or not at all; 100 is the most items one transaction writes, so no batch is split. A key given more than once takes the value of its last occurrence, as if the items were set in order. A batch that breaks a limit, or holds any item that breaks one of Q-011-01's, is refused with `422` and writes nothing. The agent retries every status but `401` and `404` here, so a refused batch arrives about ten times over four minutes; each is refused the same way and none writes anything. Answering `404` instead would stop the retries but tell the agent the job doesn't exist. Specs: `internal/edge/metadata/metadata_test.go` "metadata.set_batch" and `internal/store/items/metadata_test.go` "writes a batch of the largest size".

## Q-011-03

Every meta-data operation answers `403` when its path names a job or build the credential may not reach (`docs/security.md` "Isolation") and when the job or build doesn't exist, so no answer reveals whether another build's identifier exists. `metadata.get` answers `404` only for a missing key of a build the credential may reach, a key longer than any write takes included, so `meta-data get --default` never hides a wrong ID behind its default. A path with an empty ID, such as `/jobs//data/get`, isn't in clean form, and the router answers it `404` before authentication, as it answers every such path; `meta-data get --default` then prints its default, which is the agent's behaviour whenever neither `--job` nor `--build` names anything. Specs: `internal/edge/metadata/metadata_test.go` "negative authorization".

## Q-011-05

Thresh doesn't set `BUILDKITE_METADATA_BUILD_ID`. Without it, the agent's meta-data reads name the job's own build by its job ID. A triggered build's jobs could be given it to read the build that triggered them, which `docs/security.md` "Isolation" allows; that is for the node that implements triggers to decide.
