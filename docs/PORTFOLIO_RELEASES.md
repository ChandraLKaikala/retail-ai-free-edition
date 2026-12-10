# Coordinated releases and acceptance evidence

Implementation updated December 10, 2026. Local checks and GitHub validation are
separate from a deployed bundle, a successful workspace workload, native Delta
acceptance, and a multi-day model release. This change does not claim those live
stages have run.

## One release entry point for the shared workspace

Use **Coordinated portfolio release** in
[`ChandraLKaikala/retail-ai-free-edition`](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/workflows/portfolio-release.yml).
Its single workflow-level `databricks-shared-workspace-release` concurrency group
covers every selected repository, the core release, and the optional App. GitHub
concurrency groups are scoped to a repository; repeating a name in three
repositories does not create a shared lock. The repository validation workflows
therefore expose only `status` and `plan`, and never apply a bundle or start an
App. Pushes to `main` validate source without deploying it.

The coordinator is a manual workflow on `main`. Select a project and supply its
full 40-character **current main commit SHA**. It checks the latest push validation
run on main for that exact commit, including the expected validation job and
exact run attempt. The coordinator commit must also have successful Retail
validation. It then checks out
the immutable commit. A source marker must confirm that the target repository
has adopted this coordinator. It rechecks both target and coordinator main heads
before mutation. A superseded commit fails closed.

| Project input | Repository | Bound target | Required validation job |
| --- | --- | --- | --- |
| `retail` | `ChandraLKaikala/retail-ai-free-edition` | `free` | `validate` |
| `careflow` | `ChandraLKaikala/Careflow360` | `ci` | `static-validation` |
| `johnsnow` | `ChandraLKaikala/JohnSnowDatabricks` | `dev` | `validate` |

Use `operation=plan` first. `operation=deploy` creates a fresh plan, verifies the
existing protected bindings, applies that exact plan, and reads the deployed
configuration back. Neither operation starts a job or a Lakeflow update. Source
GitHub tokens and Databricks credentials are separated in child-process
environments. Only reviewed, commit-pinned first-party actions are permitted.

The coordinator uses Retail's existing `databricks-free` environment and its
deployment identity for the same protected workspace. Configure that environment
with a `main` branch restriction. Set the coordinator switches as **Retail
repository-level Actions variables**, since job conditions run before environment
variables become available. `PORTFOLIO_DEPLOY_ENABLED=true` explicitly enables mutations; missing or false keeps them disabled. Set
`DATABRICKS_DEPLOY_LOCKED=true` at that repository level to stop new coordinator releases. Per-repository
locks still block local plan previews; they do not replace the coordinator lock.
The former `DATABRICKS_DEPLOY_ENABLED` variable no longer enables push deployment.

### Rollout order

1. Freeze the old deployment entry points and let in-flight releases finish before
   changing their routing. A repository variable cannot stop an already-running
   process. Inspect any interrupted Databricks operation before resuming.
2. Merge the coordinator marker and read-only workflow changes in all three
   repositories. Their main-commit validation runs must pass.
3. Verify the coordinator's protected environment, existing workspace identity,
   bindings, and all three read-only previews. Then enable coordinator deployment
   explicitly and release one reviewed commit at a time.

This mutex coordinates these GitHub releases. Manual CLI deployments, scheduled
jobs, and notebook execution are outside its scope and must be coordinated by
the operator. Do not start Retail's optional pipeline while CareFlow occupies the
workspace's active pipeline allowance. The default GitHub concurrency queue can
supersede an older pending dispatch; a canceled request must be reviewed and
redispatched with the then-current source SHA. Running releases are not canceled
by a newer dispatch.

## Independent Retail core and optional App outcomes

The **Core bundle result** job finishes after deployment and resource readback.
The **Optional Retail App result** job runs only for `project=retail`,
`operation=deploy`, and explicit `deploy_app=true`, after the core has passed.
It revalidates the same source SHA and checks the App source path against the
successful core output. App start, deploy, and verification run in that separate
job with separate evidence. An App failure leaves the completed core job and its
evidence successful; the overall workflow can still be red to expose the App
failure. A skipped App is not a failed core deployment.

## Timeout and retry budgets

`.github/job_budget.py` checks the longest dependency path using every configured
task attempt. Error retries still consume budget when `retry_on_timeout=false`:
an error just before a deadline can be retried. A task costs
`timeout + max_retries * max(timeout, ceil(min_retry_interval_millis / 1000))`,
because the retry interval is measured from the previous attempt's start.
Branches use their longest path and joins wait for all dependencies. Cycles,
unknown dependencies, unbounded retries, and unreviewed nested graphs are rejected.

| Job | Configured retry path | Job deadline | Remaining allowance |
| --- | ---: | ---: | ---: |
| Retail | 10,740 seconds | 11,400 seconds (190 minutes) | 660 seconds |
| CareFlow360 | 6,000 seconds | 6,600 seconds (110 minutes) | 600 seconds |
| JohnSnow | 7,200 seconds | 7,800 seconds (130 minutes) | 600 seconds |

Every task now has explicit retry and timeout policies. Notebook tasks disable
serverless auto-optimization retries, which can otherwise add retries beyond
`max_retries`. CareFlow's tasks have zero automatic application retries; Retail
and JohnSnow retain the existing eligible error retry counts. Live readback
checks the explicit retry-policy fields. These are configuration budgets, not
observed durations or a guarantee against queue/compute delays. The finite job
deadline still stops a run that consumes its allowance. Single-writer limits,
queueing, schedules, and JohnSnow's provider hold remain in place.

## Commit-specific evidence

The coordinator retains sanitized JSON artifacts for 30 days, including failure
outcomes. Records identify repository, exact source SHA, target, workflow run and
attempt, observed UTC time, stage results, and SHA-256 hashes of reviewed input
JSON. Raw plans, configuration bodies, credentials, and provider records are not
uploaded. Core and App records are independent. A source-validation failure has
its own artifact before workspace credentials are used.

Stages are explicit: source validation, workspace authentication, plan, core
deployment, core readback, optional App, workload execution, and model acceptance.
An unexecuted stage stays `not_run` or `skipped`. The evidence writer refuses to
turn a local check, preview, or bundle deployment into runtime/model acceptance,
and refuses to overwrite a terminal failure with success in the same record.
Failed operations require a distinct workflow attempt and fresh evidence.

Retail receives the exact source SHA through `deployment_commit` and its
`source_commit` notebook parameter. CareFlow receives the source SHA through
`model_code_revision`. The target source SHA can differ from the coordinator
commit, and both identities are recorded. Retail's multi-day receipt validator
and JohnSnow's native synthetic acceptance report supply separate runtime
evidence when their required workloads actually execute.

## Shared operational monitoring

Dispatch the coordinator with `operation=monitor` to inspect the existing jobs,
pipelines, and optional Retail App without starting resources. The monitor writes
a bounded, sanitized report and distinguishes core status from optional App
status. Expected JohnSnow pause is preserved; unexpected provider execution or
authorization drift alerts. Read failures are `unknown`, never healthy.
See [the monitoring contract](https://github.com/ChandraLKaikala/retail-ai-free-edition/blob/main/docs/PORTFOLIO_MONITORING.md).
Job success alone does not prove output freshness or model acceptance.

## Platform references

- [GitHub concurrency scope and pending-run behavior](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#concurrency)
- [Databricks task retry/timeout settings](https://docs.databricks.com/aws/en/jobs/configure-task)
- [Databricks bundle task fields and automatic retry controls](https://docs.databricks.com/aws/en/dev-tools/bundles/job-task-types)
- [Databricks serverless auto-optimization](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs)
