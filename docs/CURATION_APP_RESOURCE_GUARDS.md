# Curation and App resource guards

Curation stops before publishing if more than 1,000 pending batches are present, instead of collecting unbounded manifest rows or silently publishing a subset. Both customer recency and tenure differences trigger the date refresh. The budget is an explicit operating limit requiring operator review if exceeded.

The App serializes cold warehouse discovery, stops listing after two valid IDs, rejects ambiguous case-insensitive result names and malformed rows, bounds display rows and serialized data to 1,000 rows and 2 MB, and rejects multirow results for single-row metrics. The concurrency test uses a mocked SDK and concurrent threads, not a live warehouse. It does not establish multi-process or account-wide query resource limits. No deployment or historical deletion was performed.

The App checks the warehouse response format, column count, column positions, and exact column labels before mapping inline rows. Unknown warehouse states stay redacted. A failed refresh returns a retryable 503 and releases the refresh lock for the next request. Both query entry points reject malformed arguments before warehouse access, and the App validates curation token format before reporting publication-backed metrics.

The App now counts repeated field names and JSON escaping in the per-query 2 MB display limit. It checks inline chunk descriptions against the returned rows. Score groups must share one run, have distinct supported segment labels and reconcile customer, churn and anomaly counts to the total. A mismatch withholds all three score metrics and prevents caching the response.

The grant audit rejects an effective assignment identifying another principal. Score view preparation reads up to 20 pages per direct grant inventory and stops on incomplete pagination. It copies only missing SELECT grants, rechecks the source permissions and destination identity before granting, and verifies them after the update. SQL definitions must match after trimming outer whitespace because changing literal case can alter event IDs. Formatting differences may require manual review. These checks detect observed changes and do not make concurrent permission edits atomic.

The offline candidate renderer rejects JSON numbers that overflow to infinity during parsing. The schedule report uses UTC elapsed time to cover history across clock changes and leaves ambiguous run evidence unresolved. Local verification uses synthetic SDK responses and schedule fixtures. Pull request validation, deployment and live serverless verification remain separate stages.

### SDK inline results

The Python SDK can decode absent external links as an empty list. The App and operator scripts accept that representation and null while rejecting nonempty links, malformed link fields, continuation metadata, truncation and contradictory counts. An empty links list alone does not certify a complete result.

The read-only grant review includes inherited permissions reported for the exact workspace users system group returned by a principal-filtered request. It matches the full group name against the connected SDK workspace identity, keeps all inherited privileges in its missing and extra comparisons and omits identifiers from the report. Unknown principals or a different service identity on final readback stop the review. No permissions are modified. Synthetic SDK tests cover this behavior. GitHub validation and live workspace review are separate checks.
