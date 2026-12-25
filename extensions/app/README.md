# Retail Databricks App

This source is for the existing [Retail AI Platform](https://retail-ai-platform-7474657016054534.aws.databricksapps.com) app. It uses its service principal and predefined read-only queries over the Retail tables. Grant the principal use of the selected warehouse and read access to the Retail tables it queries. Set `DATABRICKS_WAREHOUSE_ID` if the principal can see multiple SQL warehouses. With one visible warehouse, the app selects it automatically. `RETAIL_CATALOG` defaults to `workspace`.

The metrics cards format numeric warehouse results as readable values. Counts preserve exact nonnegative BIGINT values, and percentages outside 0–100 display as unavailable. Currency strings use exact integer-cent formatting, including amounts above JavaScript's safe integer range; no currency calculation passes through `Number`. This does not recover precision already lost in legacy DOUBLE storage. The Data publication card requires `SELECT` on `workspace.retail_monitoring.curation_publication` for the existing app service principal. Resolve the principal from the app resource. For another catalog, use its matching `retail_monitoring.curation_publication` table. The existing schema, catalog, and warehouse usage grants apply.

## Deploy and verify

Deployment and App compute starts require separate operator approval. First verify the existing bound `free` deployment, App identity/resource bindings and the exact source/plan. These instructions do not authorize creating another App, changing sharing or deploying unbound resources.

The deployment job in [GitHub Actions](../../docs/DATABRICKS_CI_CD.md) syncs target `free`. It deploys a snapshot to the existing app only when manually dispatched on `main` with `deploy_app=true`. For a manual deployment, sync target `free`, read `workspace.file_path` from `databricks bundle summary -t free -o json`, and deploy the `extensions/app` subdirectory there to `retail-ai-platform`. Start app compute if it is stopped. Free Edition app compute automatically stops after its allotted runtime.

Open the app and verify that its authenticated `/api/metrics` response includes populated metrics. The endpoint returns HTTP 503 when none of its queries returns usable data. If some queries fail, it returns the available data with an `unavailable` list, and the page names the affected metrics. Check the app logs and warehouse permissions if the response is unavailable. The dashboard’s churn metric classifies the current synthetic snapshot.

## Metrics request performance

The app issues its predefined dashboard queries with at most three workers per request. Historical project notes reported two live requests per version, with elapsed time changing from 3.77–8.83 seconds to 1.38–1.62 seconds and identical metric responses. Those retained observations were not reverified in the December14 audit or the candidate migration work; they are not current performance acceptance. Warehouse state and concurrent workloads can change response times.

Dashboard and chat values are rendered as text nodes. Data returned by the warehouse, chat responses, and user messages cannot supply HTML markup to the page.

The chat uses a labeled input, native keyboard submission, a visible focus indicator, and a conversation log that announces new messages. A status region announces requests in progress. On a failed send, the original question returns to an empty draft and leaves any newly typed text intact. Long answers and metric values wrap in narrow layouts.

The chat endpoint accepts a JSON object with a text `message` of at most 2,000 characters and rejects malformed requests.

The frontend checks the HTTP response and requires a nonblank text answer. HTTP failures, malformed JSON, invalid answer payloads and network failures display a safe availability message and re-enable submission. A second click while a request is pending and an empty input do not send another request. The browser stops waiting after 65 seconds so the controls can be used again. Executed-JavaScript tests cover these cases with HTTP/DOM doubles; they do not establish live authentication or browser compatibility.

Use **Refresh metrics** to retry the dashboard and pipeline history together. The control prevents overlapping refreshes in the same tab and announces incomplete results. An invalid section is withheld while other sections stay visible. A failed metrics request marks both the metrics grid and pipeline history as unavailable. A failed, missing or explicitly unavailable pipeline result is never presented as an empty run history; a valid empty array retains its separate no-runs message. The Available Tables labels use the validated `RETAIL_CATALOG` binding, including isolated development catalogs. These behaviors have offline renderer/route regressions; live browser acceptance remains separate.

Requests are limited to 16 KiB, with up to three warehouse queries per app process and a five-second wait for a query slot. Responses carry no-store and browser security headers. Missing metric rows and entirely null aggregates are reported as unavailable.

The `/healthz` endpoint reports process liveness. Complete metrics responses are cached in process for 15 seconds under the app service identity. Partial or failed results are not cached. The endpoint checks total churn and anomaly percentages against their counts and scored population at the same two-decimal precision as the warehouse query. An inconsistent score response withholds all three model sections and leaves the other cards available. Concurrent cache misses share a single in-process refresh; callers unable to obtain the refresh slot within five seconds receive HTTP 503 rather than launching another query batch. SQL requests time out after 50 seconds. Query failure logs contain only the state or exception class, not SQL error payloads.

The metrics and chat require a published curation receipt with a nonblank publication ID, matching nonblank transformation versions, and a valid publication timestamp before running curated queries.

Null or nonnumeric metric values display as unavailable. Runtime validation separately shows passed, failed and skipped checks. When model scores are available, the dashboard shows their latest source timestamp.

The app accepts only exact, predefined dashboard and chat SQL statements for execution; user messages are used solely for fixed routing and cannot supply SQL. The browser recognizes specific publication failure codes and gives a relevant retry message without rendering untrusted error text.

The App uses a fixed query router. “Customer segmentation” returns up to three frequency groups. “Predicted customer churn rate” reports the overall percentage of scored customers with probability at least 0.5, alongside counts and mean probabilities for each predicted class. These are synthetic predictions. Requests for observed or matured churn, unsupported model breakdowns, profit or gross revenue are declined. The dashboard metrics and all three model chat queries require scores for the current singleton Gold publication, one scoring run, one model run, one cutoff date, one score timestamp, unique nonblank customer identities, valid groups and churn/anomaly flags, and scores no older than 48 hours or later than the warehouse clock. Zero anomalies is meaningful only with a complete eligible score population.

“Total revenue” and “Average order value” use the published net sales aggregate. Channel sales, product and store rankings use their respective fixed queries. Requests for other date ranges or breakdowns, stock and store locations are declined. Only the customer leaderboard and customer KPI commands select named customer rows. “Quality pass rate” reads the dashboard KPI. “Pipeline status” uses the dashboard’s five most recent run records and excludes diagnostic messages.

Local App route fixtures and Spark SQL tests cover these examples. Verify the deployed App with authorized identities and compare its replies with the same scored generation and published Gold data before recording native acceptance.

The score timestamp card flags data older than 48 hours. Invalid or future timestamps show freshness as unavailable. The timestamp is interpreted in UTC when no offset is present. This is a visible dashboard indicator, not an external notification.

The Data publication card shows the curation state, published version and timestamp. A transforming or verifying state means fresh curated metrics and answers are withheld. The App compares one complete published generation before and after the separate SQL reads. Future publication timestamps and ambiguous whitespace in identities cannot authorize curated reads. An overlapping publication cannot be presented as one set of current curated figures. Previously complete dashboard responses can be cached for 15 seconds with their original publication marker. This guard depends on writers using the publication protocol.

SQL requests apply server-side limits of 1,000 rows and 2,000,000 bytes, with an independent local check on the encoded response. The app reports unavailable data when responses are truncated, paginated, or have malformed chunk metadata, duplicate column names, or invalid row widths and cell types. When supplied, the manifest, inline result and single chunk must report consistent byte counts within the warehouse request budget. It only caches complete metrics. The application does not request additional warehouse resources.

The app validates the configured SQL warehouse ID before submitting any statement. If the setting is absent, it inspects at most two warehouse entries and accepts only exactly one with a valid identity; ambiguity or invalid metadata fails closed rather than selecting an arbitrary warehouse. This never creates a warehouse.


### Review effective data grants

Run `python scripts/review_app_grants.py --catalog workspace` from the repository root using workspace authentication. It reports effective read access for the current App SQL tables, catalog, and schemas, plus surplus access on the retired anomaly and segmentation projections. The App status and active snapshot indicator help distinguish a grant review from a successful live App smoke test. Missing runtime state is reported as unavailable while the permission results remain visible. The read-only grant inventory follows up to 20 pages per resource, including empty intermediate pages. It stops if paging is incomplete or inconsistent. The command exits with a nonzero status when it finds a grant discrepancy. Check old snapshot dependencies before changing grants.
# Optional exact-decimal candidate reader

The original reader remains the default. An approved deployment can opt into
`RETAIL_MONEY_CANDIDATE_CATALOG=retail_demo_candidate_<approved_suffix>` using the
review package produced by `scripts/prepare_candidate_consumers.py`. The App
then reads version-pinned monetary outputs, verifies release/table identities
before and after queries, labels the financial release, and fails closed if it
cannot resolve that release. Operational/model metrics retain separate source
identities. This mode does not cache responses across release changes.

See [candidate consumer preparation, acceptance and rollback](../../docs/CANDIDATE_CONSUMERS.md).
The generated App package includes the exact shared helper modules; deploying
only `app.py` is insufficient for the opt-in mode. Enabling it or changing any
live resource/permission still requires separate approval and native acceptance.

### Quality evidence and App availability

The pass-rate card and the chat pass-rate answer share one read-only query. It requires exactly one terminal quality receipt with a nonblank run ID and an evaluation timestamp within the last 48 hours. Rule outcomes must add up to the total, and the percentage must agree with the passing count at one decimal place. A valid failed gate remains visible. Missing, duplicate or inconsistent evidence withholds the quality metric.

[Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) can stop an App after up to 24 hours of runtime. If the App is stopped, start the existing **retail-ai-platform** in Compute → Apps and confirm the deployment is running before opening the dashboard. A successful data job alone does not start App compute.
