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

A pull request from a fork is never built, since its code is its author's and the build would run it with the pipeline's secrets. A push to a branch with an open pull request builds twice, once for the push and once for the pull request's `synchronize`, as Buildkite does unless told otherwise.

A webhook build's environment carries `BUILDKITE_SOURCE=webhook` and, as Buildkite sets them (<https://buildkite.com/docs/pipelines/configure/environment-variables>), `BUILDKITE_PULL_REQUEST`, which is the pull request's number or `false`, `BUILDKITE_PULL_REQUEST_BASE_BRANCH` and `BUILDKITE_PULL_REQUEST_REPO`, the head repository's clone URL, both empty for a push.

## Responses

- `202` names, in `builds`, each pipeline's build: its `build_id` and `number`, or the `error` with which the pipeline refused the build, such as steps it doesn't accept. A delivery that builds nothing answers `202` with no builds.
- `200` answers a `ping`.
- `401` refuses a delivery whose signature isn't the webhook secret's.
- `500` means Thresh couldn't read the secret or write a build; GitHub marks the delivery failed, and redelivering it retries, building only the pipelines the first delivery didn't. A pipeline deleted while the delivery was handled is reported in `202` with its `error`.

GitHub may deliver an event more than once, and a person may redeliver one. Each pipeline's build of a delivery is recorded under the delivery's `X-GitHub-Delivery` in an idempotency receipt, so a redelivery answers the builds the first delivery submitted and submits none. A receipt is kept for four days, longer than GitHub keeps a delivery to redeliver.

## Locally

The Compose stack serves the route through the gateway shim. Its secret is in Moto's Parameter Store, which `aws --endpoint-url "$AWS_ENDPOINT_URL_SSM" ssm put-parameter` sets with the stack's environment exported.

Thresh doesn't report a build's state back to GitHub.
