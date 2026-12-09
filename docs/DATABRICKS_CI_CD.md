# Deploy to Databricks Free Edition from GitHub

`databricks.yml` defines bundle targets and includes the resource YAML in
`resources/`. Job tasks and Lakeflow source paths are versioned with their
notebooks. GitHub Actions runs the repository tests on pull requests and on
`main`. With deployment enabled, a successful `main` run validates the bundle,
plans the changes, and applies that exact plan. The deployment uses serverless
compute and does not start a job or pipeline run.

## One-time setup

1. Use Databricks CLI 1.30.0. Authenticate to the Free Edition workspace as the
   user who owns the current deployment. The bundle state and workspace paths
   are scoped to that identity. Use the same identity in GitHub Actions.
2. Check the existing resource ownership and run the adoption checks below.
   Review the full plan before enabling CI, especially notebook paths, catalog
   and schema, pipeline settings, and job schedules. Bind only resources that
   are not already managed under the intended target and workspace root.
3. In GitHub, create the `databricks-free` environment and restrict deployments
   to `main`. Set environment variable `DATABRICKS_HOST` to the workspace URL
   and environment secret `DATABRICKS_TOKEN` to a Databricks personal access
   token for the deployment identity. Keep the token in GitHub Secrets.
4. Set repository Actions variable `DATABRICKS_DEPLOY_ENABLED` to `true`. Run
   the repository checks workflow manually on `main` to verify the first
   deployment. Future merges deploy automatically after the tests pass.

## Plan and recovery

New resource keys in `resources/*.yml` can be created automatically. CI stops
if a known existing resource would be created again, or if the plan would
delete or replace a resource. Keep resource keys stable. To inspect a stopped
deployment, use `databricks bundle plan` with the same target and identity. To
roll back a YAML or notebook change, revert its Git commit on `main` and
inspect the resulting plan. To keep CI changes from affecting the workspace
during maintenance, disable the repository deployment variable.

The bundle deploys source files to its own workspace root. Databricks Git
folders are independent checkouts. A jobs/pipelines deployment does not pull
changes into those folders.


## Verify the existing Retail deployment

CI reuses target `free` and its existing workspace root. Run
`databricks bundle summary -t free` and check these mappings.

| Resource key | Workspace ID |
| --- | --- |
| `retail_ai_e2e_job` | `811838708955398` |
| `retail_ai_realtime_pipeline` | `1db25312-b953-48a5-8a4f-93911b371c9d` |

If a resource is unbound and no other bundle owns it, adopt it with
`databricks bundle deployment bind <key> <workspace-id> -t free`. Then run
`databricks bundle plan -t free`. The existing end-to-end job runs daily at 10 p.m. America/Chicago and triggers the
serverless Lakeflow pipeline. Run an individual update with
`databricks bundle run -t free retail_ai_realtime_pipeline`.
