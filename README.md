# temporal-rollouts

A Temporal workflow that rolls a release through dev, staging and prod with Argo CD, waits for each stage to be healthy, pauses for human approval before prod, and rolls everything back if a stage fails.

Site and diagram: https://gerardrecinto.github.io/temporal-rollouts/

```
dev --healthy--> staging --healthy--> [approve signal] --> prod --healthy--> done
 |                  |                        |                 |
 +------ any failure, reject, timeout or cancel: roll back changed stages, newest first
```

## Why Temporal for this

A deploy is a long, partly manual process that must not lose its place when a worker restarts, and must clean up after itself on every exit path. In Temporal that is plain code:

- Health polling is a timer loop in the workflow, so a slow rollout is visible in history and survives a worker restart.
- The approval gate is a signal with a timeout, not a polling script.
- Rollback is a saga: each stage records the revision it replaced before syncing, and failure, rejection, approval timeout and cancellation all unwind in reverse order.
- `status` is a query, so anyone can see where a rollout is without touching Argo CD.

## Run the tests

Needs Python 3.10+. The first run downloads the Temporal time-skipping test server, so approval timeouts of minutes or hours finish in seconds.

```
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/pytest -q
```

Seven workflow tests (happy path with approval, progressing then healthy, degraded stage, health timeout, reject, approval timeout, cancel mid rollout) and three Argo CD client tests. The workflow tests use an in-memory fake for Argo CD. The client tests run against a local stub HTTP server.

## Run it against a real server

```
temporal server start-dev                     # Temporal CLI
export ARGOCD_URL=https://argocd.example.com ARGOCD_TOKEN=...
.venv/bin/rollouts-worker &
.venv/bin/rollouts start api v2 --stage dev=api-dev --stage staging=api-stg --stage prod=api-prod:approve
.venv/bin/rollouts status rollout-api-v2
.venv/bin/rollouts approve rollout-api-v2
.venv/bin/rollouts result rollout-api-v2
```

## Trade-offs

- Health is polled from the workflow every 10 seconds. Argo CD webhooks would be faster, but polling needs no inbound network path, which matters in locked down environments. Flip to webhooks plus a signal when you have hundreds of concurrent rollouts.
- Rollback uses Argo CD's own rollback to a history id. It does not revert Git, so the Git revert is still a human step. Choose Git revert first if Argo CD auto-sync is on, or it will sync the bad revision back.
- A `Degraded` app fails the stage right away and is not retried. Transient API errors are retried 5 times with backoff.

## Not verified

The worker and CLI were run end to end against a local Temporal dev server with a stub Argo CD (start, status, approve, result). The Argo CD client has not been run against a live Argo CD. Check the sync and rollback endpoint shapes against your Argo CD version before relying on it. Not tested on EKS or GovCloud.

## Layout

```
src/rollouts/workflows.py   the saga
src/rollouts/activities.py  Argo CD calls as activities
src/rollouts/argocd.py      stdlib REST client
src/rollouts/cli.py         start, approve, reject, status, result
tests/                      time-skipping workflow tests, client tests
```

MIT licensed.
