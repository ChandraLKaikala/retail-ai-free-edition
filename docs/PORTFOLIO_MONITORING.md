# Shared operational monitoring

The Retail coordinator provides one read-only observation of the existing
Retail, CareFlow360 and JohnSnow resources in the shared workspace. In the
**Coordinated portfolio release** workflow, choose `operation=monitor` on
`main`. The project selector does not narrow monitoring; all three projects
are inspected. The monitor does not start jobs, update pipelines, start the
App, query tables, read provider records, or deploy definitions.

## Fixed resource inventory

| Project | Job | Pipeline or optional App |
| --- | --- | --- |
| Retail | `811838708955398` | Pipeline `1db25312-b953-48a5-8a4f-93911b371c9d`; optional App `retail-ai-platform` |
| CareFlow360 | `484367296292508` | Pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966` |
| JohnSnow | `1006176148395277` | Provider schedule must remain paused and `marketplace_use_authorized` must default to `false` |

The CLI entry point is:

```sh
python .github/portfolio_monitor.py \
  --output "$RUNNER_TEMP/portfolio-monitor.json" \
  --summary "$RUNNER_TEMP/portfolio-monitor.md"
```

The process requires the existing `DATABRICKS_HOST` and authentication
configuration, plus `GITHUB_REPOSITORY`, `GITHUB_SHA`, `GITHUB_RUN_ID` and
`GITHUB_RUN_ATTEMPT`. It validates the fixed workspace host, exact coordinator
repository, full commit SHA and workflow identity before making requests.
Use the protected workflow environment for credentials. The supplied output
and summary paths are overwritten with the current observation.

## What is checked

Each of the three jobs is read independently, together with at most 25
accepted run-history records from the preceding eight days. The existing
schedule checker evaluates supported daily cron schedules in their stated
timezone, with a two-hour grace window. A manual success does not replace a
missing or unsuccessful scheduled run. Recovered scheduled failures remain
visible alongside the later success. Unsupported schedules, ambiguous
history, truncated evidence that cannot cover the expected slot, malformed
metrics and read failures produce `unknown`.

The JSON retains the latest run, latest scheduled run, latest successful run
and last scheduled failure, with exact run IDs and UTC start times. Duration
fields and `attempt_number` are copied only when present as nonnegative
integers; missing values remain null and unreported. A zero is preserved.
`start_age_seconds` describes the age of a job-run observation. It does not
measure the age of the tables produced by that job. The report includes the
configured job timeout when reported and checks the single-writer setting.
See the [Jobs run API](https://docs.databricks.com/api/jobs/v2/list-runs) for
run-state, duration and attempt-number semantics.

Pipeline checks retain the observed state and, when returned, the latest
update state, update ID and creation time. The pipeline GET response uses an
ISO 8601 string for `latest_updates.creation_time`; this differs from the
integer timestamp in some update-specific responses. Duplicate IDs, future
or timezone-free timestamps, unrecognized states and malformed update
history are unknown. A failed or canceled latest update alerts even when the
pipeline itself is idle. An explicitly unhealthy pipeline also alerts. The
serverless, triggered execution contract is checked. See [Get a pipeline](https://docs.databricks.com/api/pipelines/v2/get).

The optional App is observed independently. Its stopped state is permitted;
a running App is never required to declare the core job/pipeline observation
healthy. An App error sets the portfolio status to `alert` while preserving
the separate `core_status`. An App read failure sets the portfolio status to
`unknown`, because its state was not verified. App starting/deploying states
are reported as transitions; they do not establish that the App is serving
requests. See the [Apps API states](https://docs.databricks.com/api/apps/v1/app).

The JohnSnow provider hold is an expected condition. The monitor alerts if
the schedule is unpaused, the operator flag does not default to `false`, or a
provider job run is active while that hold is expected. The monitor does not
approve provider access or establish that any provider agreement exists.

## Result and evidence

The report contains `schema_version=1`, the UTC `observed_at` time,
`repository`, full `commit_sha`, workflow run ID and attempt, `stage`,
portfolio `status`, separate `core_status`, and allowlisted observations.
The commit SHA identifies the monitoring code. It does not claim that all
three deployed jobs contain that same commit; deployment provenance belongs
in each project's separate release evidence.

`healthy` means no failure or missing expected run was found within the
bounded observation, and expected holds or optional stopped components are
permitted. `alert` means an observed policy or operational failure.
`unknown` means the observation could not establish a result. Alert takes
precedence in the aggregate when both alerts and unknowns are present; the
individual unknown records remain visible. The CLI exits 0 for a healthy
portfolio, 1 for alert/unknown, and 2 for invalid invocation or source
identity. It writes the report and summary before returning an operational
failure code. The workflow can therefore retain partial evidence.

Both `output_freshness` and `model_acceptance` are always `not_evaluated`.
Successful job runs cannot substitute for table-version reconciliation,
quality gates, model acceptance over several days, or provider authorization.
No live healthy result is claimed by adding this monitor. The checked-in
unit tests use fabricated metadata and injected read failures.

The implementation reuses the existing read-only CLI readers. Each request
has a 30-second timeout, and the fixed inventory requires nine requests.
Unexpected response content and raw exception messages are omitted from
reports. Job names, user identities, workspace paths, source records,
parameters other than the boolean provider hold observation, and secret
values are not copied. The monitor reports through the workflow summary and
JSON artifact; no email or chat notification is sent.
