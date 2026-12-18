# GitHub webhooks

Thresh builds a pipeline when its repository changes on GitHub: a GitHub webhook delivers each push and pull request to `https://<domain>/webhooks/github`, and Thresh submits a build of every pipeline whose `repository` is the delivery's repository, as `SubmitBuild` does (`internal/api/webhook`).

## Set it up

1. Choose a secret with the entropy of a credential, such as `openssl rand -hex 32`.
2. Store it in the deployment's Parameter Store as a `SecureString`:

   ```bash
   aws ssm put-parameter --name /thresh/webhooks/github --type SecureString --value "<secret>"
   ```

   Until the parameter exists, every delivery is refused with `401`.
3. On GitHub, in the repository's or the organisation's settings, add a webhook (<https://docs.github.com/en/webhooks/using-webhooks/creating-webhooks>) with:
   - payload URL `https://<domain>/webhooks/github`;
   - content type `application/json`;
   - the secret from step 1;
   - the events **Pushes** and **Pull requests**.

GitHub then sends a `ping`, which Thresh answers `200`.

A pipeline is built for a repository when its `repository` names it in any form GitHub gives: `https://github.com/<owner>/<repo>.git`, `git@github.com:<owner>/<repo>.git`, `ssh://`, `git://` or the repository's page, whatever the case and with or without `.git`.

## What a delivery builds

| Event | Builds | Commit, branch and message |
|---|---|---|
| `push` to a branch | each pipeline of the repository | the pushed commit, the branch, the head commit's message |
| `push` of a tag, or a branch deleted | nothing | |
| `pull_request` opened, synchronize (pushed to) or reopened | each pipeline of the repository, unless the pull request's head is in a fork | the head commit, the head branch, the pull request's title |
| any other action or event | nothing | |

A pull request from a fork is never built, since its code is its author's and the build would run it with the pipeline's secrets. A push to a branch with an open pull request builds twice, once for the push and once for the pull request's `synchronize`. Thresh has no setting to skip the second, where Buildkite's GitHub settings skip a pull request's build for a commit and branch already built (<https://buildkite.com/docs/pipelines/source-control/github>); [Commit statuses](#commit-statuses) says which of the two a commit's status shows.

A webhook build's environment carries `BUILDKITE_SOURCE=webhook` and, as Buildkite sets them (<https://buildkite.com/docs/pipelines/configure/environment-variables>), `BUILDKITE_PULL_REQUEST`, which is the pull request's number or `false`, `BUILDKITE_PULL_REQUEST_BASE_BRANCH` and `BUILDKITE_PULL_REQUEST_REPO`, the head repository's clone URL, both empty for a push.

## Superseded builds

A pipeline can have a newer build of a branch cancel the earlier ones, as Buildkite's **Skip Intermediate Builds** (<https://buildkite.com/docs/pipelines/configure/skipping>) and **Cancel Intermediate Builds** (<https://buildkite.com/docs/pipelines/configure/canceling-builds>) do. Set them on the pipeline, in the operator configuration or through `UpdatePipeline`, under the names Buildkite's REST API gives them:

| Setting | Cancels the branch's earlier builds that are |
|---|---|
| `skip_queued_branch_builds` | queued: being created or scheduled |
| `cancel_running_branch_builds` | running: running, failing, or blocked at a block step whose `blocked_state` is `running` |

Each has a filter, `skip_queued_branch_builds_filter` and `cancel_running_branch_builds_filter`: space-separated branch patterns, as a step's `branches` takes them, such as `!main` or `main stable-* !unstable`. An empty filter applies to every branch.

The check runs once for each new build, however it was created: by a webhook, the API, a schedule or a trigger step. It cancels the pipeline's earlier builds of the same branch, by build number, and records the reason `build #<number> of branch <branch> superseded it` on each. It skips builds that have ended or are already canceling, so a redelivered webhook, which creates no second build, or a redelivered stream record cancels nothing twice. It reads the pipeline's 500 builds before the new one, through an eventually consistent index, so it can miss a build created a moment before. Then, as in Buildkite, the next build of the branch cancels it. A build a trigger step creates in the same pipeline, on the same branch, is a new build of that branch too, so it cancels the build that triggered it while that build runs.

For a pull request, set `cancel_running_branch_builds` and `skip_queued_branch_builds` with the filter `!main` (or the pipeline's default branch). A push to the pull request then replaces the builds still running for its earlier commits, as GitHub Actions' `concurrency: cancel-in-progress` does. A push to a branch with an open pull request creates two builds of the same commit, and the second cancels the first.

## Responses

- `202` names, in `builds`, each pipeline's build: its `build_id` and `number`, or the `error` with which the pipeline refused the build, such as steps it doesn't accept. A delivery that builds nothing answers `202` with no builds.
- `200` answers a `ping`.
- `401` refuses a delivery whose signature isn't the webhook secret's.
- `500` means Thresh couldn't read the secret or write a build; GitHub marks the delivery failed, and redelivering it retries, building only the pipelines the first delivery didn't. A pipeline deleted while the delivery was handled is reported in `202` with its `error`.

GitHub may deliver an event more than once, and a person may redeliver one. Each pipeline's build of a delivery is recorded under the delivery's `X-GitHub-Delivery` in an idempotency receipt, so a redelivery answers the builds the first delivery submitted and submits none. A receipt is kept for four days, longer than GitHub keeps a delivery to redeliver.

## Locally

The Compose stack serves the route through the gateway shim. Its secret is in Moto's Parameter Store, which `aws --endpoint-url "$AWS_ENDPOINT_URL_SSM" ssm put-parameter` sets with the stack's environment exported.

A GitHub stand-in, `internal/adapters/github/githubtest`, serves the API calls commit statuses make, for specs; the stack itself reports nothing to GitHub.

## Commit statuses

When a GitHub App is configured, the reactor reports each build a delivery submitted on its commit, as a commit status in the context `thresh/<pipeline slug>` (<https://docs.github.com/en/rest/commits/statuses>):

| Build | Commit state |
|---|---|
| scheduled, running, blocked, failing or canceling | `pending` |
| passed | `success` |
| failed | `failure` |
| canceled, skipped or not run | `error` |

It posts when the build is created and whenever the commit state or its description changes, so a build posts `pending` again as `Running` once its first job starts, and a build a retry reopens goes back to `pending`. The context belongs to the newest build of the commit: once a newer delivery builds the same commit, as a pull request's build does after the branch push's, the older build posts nothing more, so its end, such as being canceled as superseded, never hides the newer build's state. A build from the native API or a trigger step posts nothing, nor does a pipeline whose repository isn't on github.com.

To turn it on:

1. Create a GitHub App with the repository permissions **Commit statuses: Read and write** and **Contents: Read-only** and no others, and no webhook of its own; Contents is what [Private repositories](#private-repositories) needs, and an app without it reports statuses alone (<https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app>).
2. Install it on the repositories whose pipelines report.
3. Generate its private key, and put the PEM in the SecureString parameter `/thresh/github/app-private-key`.
4. Set the deployment's `github_app_id` to the app's ID and apply, so the reactor and the edge are told the ID and allowed the parameter. A reactor that can't read or parse the key logs `reporting commit statuses is off` and reports nothing until its next start.

The description says more than the state: `Scheduled`, `Running` or `Blocked` while pending, then `Passed`, `Failed`, `Canceled`, `Skipped` or `Not run`, and a status is posted when either changes.

The reactor reads the key when it starts, and mints an installation token per repository, which it keeps until five minutes before it expires. Each request to GitHub gives up after five seconds, since the reactor handles a shard's records one at a time. A status GitHub doesn't answer, or answers with another error, fails the stream record, which is redelivered: posting a state again repeats what GitHub shows. A status GitHub will never accept is logged as `status: GitHub refused it` and dropped: one for a repository the app isn't installed on, without permission there, or for a commit it doesn't have. A record the stream's recovery replays after later ones may post an older state; the build's next change corrects it.

## Private repositories

With the same GitHub App, a job checks out its pipeline's repository on github.com, public or private, with no credential stored anywhere. Every environment's agent sources the environment hook `images/hooks/environment` before checkout. For a repository on github.com, whether its URL is `https://github.com/…`, `git@github.com:…` or `ssh://git@github.com/…`, the hook configures git, through git's environment and nothing written to disk, to:

- fetch github.com over HTTPS, since an SSH URL becomes the HTTPS one;
- ask a credential helper for github.com, and no other helper, which runs `buildkite-agent secret get GITHUB_TOKEN` each time git needs a credential.

The edge answers `GITHUB_TOKEN` for a job with a token it mints for the GitHub App's installation, narrowed to the job's pipeline repository and to the permission **Contents: Read-only** (<https://docs.github.com/en/rest/apps/apps#create-an-installation-access-token-for-an-app>). The token can read that one repository's contents and do nothing else, and it expires within an hour. The job's own commands see the same git configuration, so a `git fetch` in a step reads the repository too. `secret get` adds the token to the job log's redactor, and the helper hands it to git on a pipe, never in an argument or the environment.

A secret named `GITHUB_TOKEN` stored for the pipeline or its cluster wins, and nothing is minted: store one to give a pipeline more than reading its own repository. A pipeline whose repository isn't on github.com, is one the app isn't installed on, or is one GitHub refuses a token for, as when the app isn't granted **Contents**, gets the answer any secret it may not read gets, `404`, and git then fails as it would with no credential. An edge that can't read or parse the key logs `edge: minting GITHUB_TOKEN is off` and answers every job so until its next start. A job of one pipeline can't get a token for another pipeline's repository: the edge reads the repository from the job's own pipeline.

