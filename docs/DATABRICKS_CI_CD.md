# Deploy to Databricks Free Edition from GitHub

## Current release entry point — December 10, 2026

Repository pushes and pull requests validate source. Manual repository workflows
only inspect schedules (`operation=status`) or preview a plan (`operation=plan`).
Deploy definitions through **Coordinated portfolio release** in the Retail
repository, supplying the target repository's current full main SHA after its
validation passes. Core deployment and optional Retail App results are separate.
See [coordinated releases, rollout, budgets, and acceptance evidence](PORTFOLIO_RELEASES.md)
for the current procedure. No live execution of this new release path is claimed.


`databricks.yml` defines the bundle targets and versioned resources. The original
repository-local deployment route has been superseded by the shared coordinator.

Historical deployment evidence (before coordinator adoption):

The [workflow run for commit `114440b`](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/runs/48472554122) validated and deployed the bundle and app using the `databricks-free` environment.


## One-time setup

1. Use Databricks CLI 1.30.0. Authenticate to the Free Edition workspace as the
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
4. Configure the Retail coordinator's `databricks-free` environment with the
   same deployment identity, then follow the coordinated rollout guide. The Retail repository-level
   variable `PORTFOLIO_DEPLOY_ENABLED=true` enables coordinator mutations. Existing
   `DATABRICKS_DEPLOY_ENABLED` variables no longer enable push deployment.

## Free Edition and release checks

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

## App dependency updates

Edit the [app dependency inputs](../extensions/app/requirements.in) and rebuild the
[app lock](../extensions/app/requirements.txt) for Databricks Apps on Linux and Python 3.11.
Run the hash-verified install, dependency audit, and local app checks before
deploying the app.

```sh
uv pip compile --python-version 3.11 --python-platform x86_64-manylinux_2_28 \
  --only-binary=:all: --generate-hashes --no-header --no-annotate \
  extensions/app/requirements.in --output-file extensions/app/requirements.txt
```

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

## Read the scheduled run status

On `main`, run the workflow with `operation=status` to inspect scheduled
job history with read-only Jobs API requests and skips the release test suite. The read-only status path remains available while deployments are locked. It
checks the latest supported daily slot in the schedule’s configured time zone,
allows two hours for delay, and reports a bounded window of up to 25 runs over
eight days. The report keeps manual successes distinct from periodic runs and
retains the last observed periodic failure after later successes. A paused
schedule reports its configured state.

This check reports scheduling activity. The project’s data quality checks
verify whether the published data is current.

## Plan and recovery

Run the workflow on `main` with **operation** set to `plan` for an
authenticated preview. The workflow checks the workspace URL, makes a
read-only Jobs API request, and prints the allowed resource actions. HTTP
errors are reported by status code. The response body and temporary plan
files stay off the workflow log. Use the shared coordinator to deploy a fresh
reviewed plan for the exact validated source commit and verify the live bindings.

| Change | How to verify |
| --- | --- |
| Install | Validate the target and identify the existing workspace resources. A preview can show creation of new keys after all protected keys are bound. |
| Migrate schema | Test the data migration on generated data. Check that the deployment preview proposes an in-place update for each affected bound resource. |
| Repair ownership | Check the live workspace resource `id` and follow this guide’s adoption procedure before retrying. |
| Roll back source | Revert the source commit on `main`, review the preview, then deploy and verify the original bindings. Use the project’s data recovery procedures for persisted Delta state. |


CI checks Free Edition compute settings before applying the saved plan. It stops if an existing workspace ID changes or the
plan contains an unexpected action. New resource keys can be created. After
deployment, read-only smoke checks confirm the existing bundle bindings and
the live job schedules and pipeline settings. The job keeps its existing schedule
and executes the AvailableNow task. The optional managed pipeline is not started
by deployment or by this job.

Set the Retail repository Actions variable `DATABRICKS_DEPLOY_LOCKED=true` to
block new coordinated mutations. Source validation and read-only status remain
available. A lock cannot stop an in-flight process; wait for or investigate an
interrupted release before resuming. Repository-local locks only gate local
previews. Push-triggered deployment has been removed.

To inspect a blocked deployment, run `databricks bundle plan` with the same
target and identity. To roll back a source or configuration change, revert
the Git commit on `main` and inspect the resulting plan.

The bundle deploys source files to its own workspace root. Databricks Git
folders are independent checkouts. A jobs/pipelines deployment does not pull
changes into those folders.


## Verify the existing Retail deployment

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

The experimental dev target defaults to the separate pre-provisioned retail_demo_dev catalog; the adopted free target stays unchanged. Required UTC configuration is verified before schema writes and optional setting failures are reported. Initial financial collection is bounded and reconciled; one payable map replaces three maps. Historical catch-up returns only the bounded next dates via SQL. Agent evaluations cache only when an explicit reviewed deployed SHA-256 is supplied; absent identity disables caching. Active corpus bounds are 1,000 documents and 10 million characters. The scheduled business date uses UTC job start date in both ingestion and streaming. Live acceptance and stronger override protection remain necessary; no new catalog was created by this change.

Registry registration recovery now enumerates all pages before deciding whether to register, with 100 pages of 100 versions, duplicate identity and token checks. Missing streaming dates are filtered against Spark-side landing metadata before collecting seven dates. Manual landing checks one file, rather than collecting the entire directory on the driver. Recovery still scans directory metadata in Spark; replacing that scan with an authoritative durable landing index is open. Live behavior for empty landing directories, file-not-found errors, and the deployed MLflow client requires isolated acceptance.

Historical opt-in behavior before coordinator adoption: optional App deployment required a manual workflow dispatch with deploy_app=true after the core bundle release. The current coordinator gives the App a separate job and evidence. Automatic core deployments no longer start or deploy the App. This is an opt-in phase, not an independently authorized App-only workflow. Manual maintenance SQL is parameterized with the target catalog and is inspection-only; the existing notebook retains the explicit recovery/retention gate. A winter/summer schedule contract verifies the UTC next-day business-date convention. The optional Lakeflow pipeline should remain idle while Careflow's pipeline is active; check the existing pipeline and job inventory before a manual update. That older implementation had no cross-project lock. The current coordinator supplies the release mutex described above; live concurrency acceptance remains pending. Historical logical retention requires a separately reviewed recovery and reader-pinning policy; do not delete data to reduce quota.

### Release evidence validation

Protected release checks require unique, valid resource identities and the exact triggering commit. The saved configuration, plan and summary must be bounded JSON objects without duplicate keys or nonfinite values. Plans cannot mutate SQL warehouses or classic clusters. Live readback must match the protected job's single-writer limit, queue, task graph, retry settings, positive timeouts and schedule. The Jobs API may omit an explicit zero retry count. Schedule reports decline to certify malformed, duplicate or future run evidence.

Only reviewed action families pinned to immutable commits can access their declared workflow roles, and the protected shell step remains the only consumer of Databricks secret expressions. Static compatibility tests also inspect literal interpolated SQL and reject dynamic or sub-seven-day VACUUM retention and unsupported Spark/GPU APIs.

### Production evidence checks

Historical curation reuses a certificate only when its manifest contains one completed receipt with a valid business date and ordered completion timestamps. Publication checks for exactly one manifest row per fenced candidate batch before and after promotion. It rejects malformed table identifiers, unsupported control states, invalid batch dates, and malformed readback counts.

Weekly model release selection requires one verified receipt per week. Model promotion requires finite, in-range incumbent comparison metrics when an incumbent is available. Maintenance validates checkpoint JSON and receipt identities against the configured landing subtree and caps inspection at 100,000 receipts. These checks preserve the existing checkpoint and serving resources.
