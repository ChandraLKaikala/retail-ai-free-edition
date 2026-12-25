# Curation and App resource guards

Curation stops before publishing if more than 1,000 pending batches are present, instead of collecting unbounded manifest rows or silently publishing a subset. Both customer recency and tenure differences trigger the date refresh. The budget is an explicit operating limit requiring operator review if exceeded.

The App serializes cold warehouse discovery, stops listing after two valid IDs, rejects ambiguous case-insensitive result names and malformed rows, bounds display rows and serialized data to 1,000 rows and 2 MB, and rejects multirow results for single-row metrics. The concurrency test uses a mocked SDK and concurrent threads, not a live warehouse. It does not establish multi-process or account-wide query resource limits. No deployment or historical deletion was performed.

The App checks the warehouse response format, column count, column positions, and exact column labels before mapping inline rows. Unknown warehouse states stay redacted. A failed refresh returns a retryable 503 and releases the refresh lock for the next request. Both query entry points reject malformed arguments before warehouse access, and the App validates curation token format before reporting publication-backed metrics.
