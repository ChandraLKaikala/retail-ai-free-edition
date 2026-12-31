# Deploy to Databricks Free Edition from GitHub

`databricks.yml` defines bundle targets and includes the resource YAML in
`resources/`. Job tasks and Lakeflow source paths are versioned with their
notebooks. GitHub Actions runs the repository tests on pull requests and on
`main`, including the contract and serverless compatibility tests. An explicit dispatch on `main`, or a push to `main` with automatic deployment
enabled, validates the bundle and applies the reviewed plan. A manual dispatch
with `deploy_app=true` additionally deploys a snapshot to the existing
`retail-ai-platform` app and starts it if necessary; this opt-in defaults to false.
Deploying job and pipeline definitions does not trigger either resource.

The [workflow run for commit `114440b`](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/48472554122) validated and deployed the bundle and app using the `databricks-free` environment.

The protected triggered pipeline uses the Databricks CURRENT runtime channel. The release check rejects Preview in the resolved bundle, saved plan, and live pipeline readback. A missing channel uses the Databricks CURRENT default.

## Credential scan

CI retries the pinned Gitleaks download up to twice for transient HTTP failures,
timeouts or refused connections. A failed download or checksum mismatch blocks
validation. Both Git history and the current checkout must pass the scan.

## Saved plan compatibility

The bundle requires CLI 1.32.0 or newer, including local validation. Use
exactly CLI 1.32.0 for the guarded preview and deployment. Regenerate any older saved
plan: the release check accepts only plan format 3 from this exact CLI.
An update can now change a resource ID. The guard stops for review unless
`changes_id` is absent or exactly `false` on every resource and field change.

## One-time setup

1. Use Databricks CLI 1.32.0. Authenticate to the Free Edition workspace as the
   user who owns the current deployment. The bundle state and workspace paths
   are scoped to that identity. Use the same identity in GitHub Actions.
2. Check the existing resource ownership and run the adoption checks below.
   Review the full plan before enabling CI, especially notebook paths, catalog
   and schema, pipeline settings, and job schedules. Bind only resources that
   are not already managed under the intended target and workspace root.
3. In GitHub, create the `databricks-free` environment and restrict deployments
   to `main`. Set environment secret `DATABRICKS_HOST` to the workspace URL
   and environment secret `DATABRICKS_TOKEN` to a Databricks personal access
   token for the deployment identity.
4. Dispatch the repository checks workflow on `main` to deploy after
   validation. Set repository Actions variable `DATABRICKS_DEPLOY_ENABLED` to
   `true` only if pushes to `main` should also deploy automatically.

## Public source refresh

The publisher uses one two-minute polling budget per statement after submission and caps each poll request timeout to the remaining time. If polling stops before SQL reaches a terminal state, it requests cancellation and the workflow fails. Cancellation can race a commit. Before replaying a failed publication, inspect the logged statement ID and the latest snapshot or history receipt.

The snapshot and history stages are attempted independently. The public SQL readback rejects paged or mismatched statement evidence. A failed source or write stays visible as a failed workflow after both paths are attempted. Publication still requires the exact current main commit and its successful validation. The refresh allows up to fifteen minutes of polling delays for the exact main push run or its required job to appear and pass. A completed run without the required job, failed or ambiguous evidence, or an advanced main branch blocks publication. The workflow has a 35-minute overall limit.

**Refresh public source data** runs daily at 09:17 UTC. To run it on demand, select the
workflow in GitHub Actions and dispatch it from `main`. It uses the existing
`databricks-free` environment and honors the repository variable
`DATABRICKS_DEPLOY_LOCKED`. Set that variable to `true` to pause new writes.

The runner installs a hash-pinned DuckDB wheel from PyPI in a temporary Python
environment. It fetches and validates the bounded snapshot and stages the history
Parquet in temporary runner storage without Databricks credentials. The job has
a 20-minute deadline. Before publication, it requires a successful
`validate` job on the latest push validation attempt for the exact
current `main` commit. If validation is pending or `main` advances, dispatch
the workflow from the current `main` after validation passes. The final step
uses the environment credentials to publish the snapshot first and the history
second to the dedicated Databricks volume. A history publication failure fails
the run and can leave the snapshot updated. Check the publish step before
re-running from the validated `main` commit.

## Free Edition and release checks

After the release step starts, its Actions summary records the exact run and
attempt, saved-plan validation, core apply completion, and the read-back result.
The summary identifies which stage failed. An apply that completed before a
read-back failure still needs live verification.

The saved-plan guard and live read-back compare each protected job task's
notebook and source, environment, or bound pipeline and refresh setting with
the resolved target. Matching job IDs and task names cannot certify the
correct executable targets on their own.

The installer retries transient download errors at most twice using the official
Databricks CLI release and a bounded time budget. The same pinned checksum
must pass before extraction. A checksum mismatch stops installation.

The workflow checks reachable Git history and the checkout for credentials
with a checksum-pinned scanner. The deployment also verifies the
Databricks CLI release checksum before it receives workspace credentials. Credential values, findings, and reports
stay out of GitHub Actions logs and artifacts. A detected match stops the
workflow for local redacted review. The dependency audit checks the resolved
test packages and the app dependency manifest against public advisories.

The notebook contract tests reject classic Spark access, unsupported
streaming and caching calls, DBFS root dependencies, retention safety
bypasses, and additional SQL warehouse creation. Reported driver collections
and cross joins need a code review of their actual input bounds. An
authenticated preview checks environment dependencies, protected resource
bindings, and live bundle plan actions using the deployed target. The workflow
summary records the exact commit, bundle target, operation, and completion
time.

The static driver-read check treats a literal DataFrame limit as a row bound
when it follows the last operation that could add rows. A join, union,
generator expression, or unknown transform after a limit needs review before
collecting its results. Plain column-name projections and filters preserve the
limit for this check.

## App dependency updates

The static compatibility suite lists SQL CROSS JOIN review candidates with
file and line locations. Review the cardinality and input bounds for each
candidate. Intentional, bounded joins remain supported.

Edit the [app dependency inputs](../extensions/app/requirements.in) and rebuild the
[app lock](../extensions/app/requirements.txt) for Databricks Apps on Linux and Python 3.11.
Run the hash-verified install, dependency audit, and local app checks before
deploying the app.

```sh
uv pip compile --python-version 3.11 --python-platform x86_64-manylinux_2_28 \
  --only-binary=:all: --generate-hashes --no-header --no-annotate \
  extensions/app/requirements.in --output-file extensions/app/requirements.txt
```

The scheduled quality gate bounds enabled metadata to the repository-reviewed rule count. Oversized configurations fail before evaluating rule queries.

## Delta migration acceptance

CI uses temporary generated Delta tables to verify a clean install, repeat
setup, an additive column, a legacy reader projection, an incompatible
writer rejection, version restore, and recovery from a partial publication.
Capture the Delta version and verify the existing readers and writers before
an incompatible production change. Approve the migration with a tested
recovery path for the affected tables. Pause or coordinate affected writers
before a state-changing restore. Reverting the Git commit only rolls back
source files and resource settings.

Use a dedicated GitHub environment with an explicit `main` branch rule.
Give its deployment identity access to the bound bundle state and resources
it manages. The Jobs API authentication check proves access to the workspace.
Review effective workspace roles and grants separately.

The protected task check verifies notebook base parameters in the saved plan and
the live Jobs response. The protected schedule, execution dependencies,
queue, concurrency, retries, retry interval and timeouts are compared before applying the
plan and after deployment. Differences stop validation without logging parameter
values. Databricks may omit an empty parameter map.
An omitted `min_retry_interval_millis` means zero for this guard. Explicit
`disable_auto_optimization` settings must also match; its omitted API default is false.

## Read the scheduled run status

The status report uses the two-hour observation window after the expected daily tick. A periodic run that starts later remains visible in history without certifying the expected slot.

On `main`, run the workflow with `operation=status` to inspect scheduled
job history with read-only Jobs API requests and skips the release test suite. The workflow
uses a separate
concurrency group and remains available while deployments are locked. It
checks the latest supported daily slot in the schedule’s configured time zone,
allows two hours for delay, and reports a bounded window of up to 25 runs over
eight days. The report keeps manual successes distinct from periodic runs and
retains the last observed periodic failure after later successes. A paused
schedule reports its configured state.
A full history window whose oldest run starts at or after the expected slot
reports `HISTORY_LIMIT_REACHED` when a periodic run was not observed. Other runs
at that same timestamp could be outside the window. Malformed cron or timezone
metadata reports `SCHEDULE_NOT_EVALUATED`.

This check reports scheduling activity. The project’s data quality checks
verify whether the published data is current.

## Plan and recovery

Retail quality results record the evaluated rule revision as a SHA-256 digest
of the rule identity, dataset and field, rule type, severity, configured
threshold, and exact query. Both latest and append-only history retain the
digest. The history schema adds one nullable column and older entries remain
unversioned. The SQL allowlist and quality rule migrations retain their
existing signatures.

Run the workflow on `main` with **operation** set to `plan` for an
authenticated preview. The workflow checks the workspace URL, makes a
read-only Jobs API request, and prints the allowed resource actions. HTTP
errors are reported by status code. The response body and temporary plan
files stay off the workflow log. Select `deploy` to generate a fresh plan,
check the same restrictions, apply it, and verify the live bindings.

| Change | How to verify |
| --- | --- |
| Install | Validate the target and identify the existing workspace resources. A preview can show creation of new keys after all protected keys are bound. |
| Migrate schema | Test the data migration on generated data. Check that the deployment preview proposes an in-place update for each affected bound resource. |
| Repair ownership | Check the live workspace resource `id` and follow this guide’s adoption procedure before retrying. |
| Roll back source | Revert the source commit on `main`, review the preview, then deploy and verify the original bindings. Use the project’s data recovery procedures for persisted Delta state. |


If an upgrade reports evaluation errors for QR004, QR007, QR035, and QR036,
start from the setup task so it can migrate the exact previously reviewed SQL
stored in the quality rules table. Setup updates the expressions while preserving
operator thresholds and enabled flags. Confirm that the four rules evaluate and
that the quality gate passes before accepting a new publication.


CI checks Free Edition compute settings before applying the saved plan. It stops if an existing workspace ID changes or the
plan contains an unexpected action. New resource keys can be created. After
deployment, read-only smoke checks confirm the existing bundle bindings and
the live job schedules and pipeline settings. The Databricks job keeps
its existing schedule and runs AvailableNow. The separate Lakeflow pipeline is on demand.

Set the repository Actions variable `DATABRICKS_DEPLOY_LOCKED=true` to block
both manual dispatch deployments and automatic push deployments. Repository
validation still runs. Cancel any deployment workflow already queued or
running and check its Databricks state before resuming deployments. Clear the
lock to allow deployment again. Keep `DATABRICKS_DEPLOY_ENABLED=true` only
when pushes to `main` should deploy automatically.

To inspect a blocked deployment, run `databricks bundle plan` with the same
target and identity. To roll back a source or configuration change, revert
the Git commit on `main` and inspect the resulting plan.

The bundle deploys source files to its own workspace root. Databricks Git
folders are independent checkouts. A jobs/pipelines deployment does not pull
changes into those folders.


## Verify the existing Retail deployment

Runtime validation stores exception types in the latest and historical check rows. Use the check name, run ID and task outcome for diagnosis before reviewing authorized workspace diagnostics. Raw backend messages are excluded from these result tables.

CI reuses target `free` and its existing workspace root. Run
`databricks bundle summary -t free` and check these mappings.

| Resource key | Workspace ID |
| --- | --- |
| `retail_ai_e2e_job` | [`811838708955398`](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/811838708955398) |
| `retail_ai_realtime_pipeline` | [`1db25312-b953-48a5-8a4f-93911b371c9d`](https://dbc-11dcf304-ed66.cloud.databricks.com/pipelines/1db25312-b953-48a5-8a4f-93911b371c9d) |

If a resource is unbound and no other bundle owns it, adopt it with
`databricks bundle deployment bind <key> <workspace-id> -t free`. Then run
`databricks bundle plan -t free`. The existing end-to-end job runs daily at
10 p.m. in the America/Chicago time zone and runs AvailableNow streaming.
The Lakeflow pipeline and GenAI notebook run on demand. Run an individual pipeline update with
`databricks bundle run -t free retail_ai_realtime_pipeline`.


For a manual app deployment or post-deployment metrics check, see the
[app README](../extensions/app/README.md). The Retail Gold Explorer is a
separate Workspace draft. Keep its definition in GitHub and excluded from
bundle file sync to avoid a duplicate dashboard.

### Screenshot runtime safeguards

Retail Silver casts both customer date fields to DATE explicitly. Malformed inputs become null and remain available to the appropriate data quality rules.

The experimental dev target defaults to the separate retail_demo_dev catalog, which the operator must provision; the adopted free target stays unchanged. Required UTC configuration is verified before schema writes, required Volume creation fails the task if unavailable, and optional setting failures are reported. Initial financial collection is bounded and reconciled; one payable map replaces three maps. Historical catch-up returns only the bounded next dates via SQL. Agent evaluations run afresh for every invocation; a reviewed deployed SHA-256 identifies acceptance evidence and does not enable result caching. Active corpus bounds are 1,000 documents and 10 million characters. The scheduled business date uses UTC job start date in both ingestion and streaming. Live acceptance and stronger override protection remain necessary; no new catalog was created by this change.

Registry registration recovery now enumerates all pages before deciding whether to register, with 100 pages of 100 versions, duplicate identity and token checks. Missing streaming dates are filtered against Spark-side landing metadata before collecting seven dates. Manual landing checks one file, rather than collecting the entire directory on the driver. Recovery still scans directory metadata in Spark; replacing that scan with an authoritative durable landing index is open. Live behavior for empty landing directories, file-not-found errors, and the deployed MLflow client requires isolated acceptance.

Optional App deployment now requires a manual workflow dispatch with deploy_app=true, after the same validated core bundle release. Automatic core deployments no longer start or deploy the App. This is an opt-in phase, not an independently authorized App-only workflow. Manual maintenance SQL is parameterized with the target catalog and is inspection-only; the existing notebook retains the explicit recovery/retention gate. A winter/summer schedule contract verifies the UTC next-day business-date convention. The optional Lakeflow pipeline should remain idle while Careflow's pipeline is active; check the existing pipeline and job inventory before a manual update. No automatic cross-project lock or live resource concurrency test is claimed. Historical logical retention requires a separately reviewed recovery and reader-pinning policy; do not delete data to reduce quota.

Starting a stopped App can restart its previous snapshot. The guarded workflow
waits up to two minutes for in-progress App deployments before submitting a new
snapshot. The release check verifies the new snapshot's exact deployment ID.


### Release evidence validation

Protected release checks require unique, valid resource identities and the exact triggering commit. The saved configuration, plan and summary must be bounded JSON objects without duplicate keys or nonfinite values, including numeric literals that overflow to infinity. Plans cannot mutate SQL warehouses or classic clusters. Live readback must match the protected job's single-writer limit, queue, task graph, retry settings, positive timeouts and schedule. The Jobs API may omit an explicit zero retry count. Schedule reports decline to certify malformed, duplicate or future run evidence. The bounded Jobs list response must use recognized trigger, state and result values, agree with the requested time window, and have valid start/end chronology. An unsupported timezone leaves the schedule unclassified while valid historical run evidence remains available.

The CI compatibility check rejects SQL `CACHE TABLE`, `UNCACHE TABLE`, and `CLEAR CACHE`, including notebook SQL cells. It also rejects the corresponding Spark Catalog cache methods. Keep intermediates in supported execution paths such as bounded DataFrame transformations or a managed Delta table when reuse requires materialization.

Only reviewed action families pinned to immutable commits can access their declared workflow roles, and the protected shell step remains the only consumer of Databricks secret expressions. Static compatibility tests also inspect literal interpolated SQL and reject dynamic or sub-seven-day VACUUM retention and unsupported Spark/GPU APIs.

### Production evidence checks

Historical curation reuses a certificate only when its manifest contains one completed receipt with a valid business date and ordered completion timestamps. Publication checks for exactly one manifest row per fenced candidate batch before and after promotion. It rejects malformed table identifiers, unsupported control states, invalid batch dates, and malformed readback counts.

Weekly model release selection requires one verified receipt per week. Model promotion requires finite, in-range incumbent comparison metrics when an incumbent is available. Maintenance validates checkpoint JSON and receipt identities against the configured landing subtree and caps inspection at 100,000 receipts. These checks preserve the existing checkpoint and serving resources.

Schedule reporting accepts only history for the requested job. A run counts as
successful after Databricks reports both termination and success.

The read-only status report shows the latest successful scheduled run separately
from successful runs across all triggers, so a manual run cannot establish fresh
scheduled output. If two periodic runs for the latest slot have the same start
time, the report retains observed success and failure IDs and marks the slot's
ordering as ambiguous. Dataset freshness is a separate check.

### Required local Spark regression environment

The validation job now installs test-only `pyspark==3.5.8`, uses the immutable [first-party setup-java commit](https://github.com/actions/setup-java/commit/b6effb05e454b25005698d916606bdc6ffcbf961) with Temurin 17, verifies the PySpark import and sets `SPARK_LOCAL_IP=127.0.0.1` for pytest. The two generated Spark regressions use ordinary required imports, so a missing dependency fails. This does not install PySpark in the Databricks workload or establish native Delta/Unity Catalog acceptance.

The first audit PR run stopped during scanning on two file-digest false positives. `.gitleaksignore` contains only the four proved historical commit/file/rule/line fingerprints; current digest evidence separates paths and SHA-256 values. Full rule/path scanning remains active and a generated canary was detected. See [the retained failure and correction evidence](audit/2026-12-14/ci-followup-evidence.json).

### Concurrent owner scanner correction

A later owner commit introduced `.gitleaks.toml` with only a path allowlist. A generated credential pattern outside that path escaped detection because the custom configuration did not extend built-in rules. The corrected config explicitly sets `[extend] useDefault=true`; no path exemption remains. Only the four individually proved historical digest fingerprints are ignored. Both inside/outside canaries are detected, and a regression requires defaults and exact exceptions. Owner main run49261486048 reported326 passes/one skip and skipped its deployment job; its success does not certify the missing Spark coverage or previous secret rules. Current main-push deploy variables and environment policy must still be verified.

## Verify the serverless environment specification

The saved-plan guard and post-deployment readback compare job environment specifications as well as task `environment_key` references. A matching key alone does not prove that the runtime version or dependencies match the reviewed bundle. Changed or missing environment declarations, duplicate keys, altered dependencies, and conflicting runtime aliases stop verification. This guard performs no deployment or runtime mutation.

The comparison accepts reordered declarations and pinned pip dependencies, omitted versus empty dependency lists, and the documented legacy `client` alias when it agrees with `environment_version`. Java dependency order is retained. Jobs that use notebook environments without an explicit job environment keep that behavior. The guard compares all specification fields; it does not attest the installed packages or the contents of a referenced custom base-environment file. Those require separate native evidence. See the official [Jobs environment schema](https://docs.databricks.com/api/jobs/v2/get-job) and [serverless environment configuration](https://docs.databricks.com/aws/en/compute/serverless/dependencies).

Generated regression tests exercise changed specifications through saved update, saved skip and readback paths. No live settings, dependency pins, resource bindings or schedules are changed by this correction.

The read-only schedule reporter treats an absent or malformed schedule object as `SCHEDULE_NOT_EVALUATED`, while retaining independently observed prior run failures. Invalid metadata never establishes a missed schedule or successful execution, and the reporter does not change schedules.

The required repository check exercises the public history Parquet contract with its hash-pinned DuckDB dependency on Python 3.12. A wheel installation or import failure fails this check.

The read-only schedule diagnostic uses a single UTC cutoff for its bounded Jobs history. It reports tied periodic timestamps as ambiguous, and a terminated run without a result as unavailable rather than as a failed execution.

The saved deployment plan must use the supported integer schema version and object-shaped entries. The guard checks both the current binding and any explicitly proposed identity before an in-place update.

The credential check validates one bounded Jobs API response. Error-shaped payloads, ambiguous JSON, and malformed job identities cannot certify authentication.

The Retail demand baseline checks exact membership against the pinned product list, the selected publication and input versions, forecast date bounds, and finite backtest and holdout evidence before replacing the active output. The first-issue archive checks nonempty, one-origin, one-row-per-product evidence before inserting. A zero-unit holdout keeps WAPE unavailable. The quality gate compares exact ratios within the warehouse's signed BIGINT count limits and rounds percentages only for display.

The public refresh checks the push run and attempt again just before credentialed publication. If GitHub starts a rerun during validation, publication waits for evidence from the new attempt within the existing time budget.

Saved plans and live readback also reject unexpected Git sources, job parameter overrides, classic compute and task libraries. Lakeflow task options must match the reviewed bundle including full-refresh behavior. Invalid queue and concurrency evidence fails with a specific diagnostic; one-level foreach cannot hide unsupported nested tasks.
