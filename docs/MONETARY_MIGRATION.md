# Retail USD Decimal candidate and migration procedure

**Status: reconstruction, repeated refresh, publication, consumer adapters and rollback are implemented; native historical verification and separate migration approval remain required.** The active batch and streaming tables retain their existing physical schemas and reader bindings. `RET-MONEY-001` is not a completed data migration. No workspace data, Delta history, checkpoint, schedule or consumer binding was changed by this work.

## Purpose and scope

`retail_monetary_contract.py` defines `retail-usd-decimal-v2`. `retail_money_migration.py` reconstructs six converted Bronze candidates and twelve monetary Silver/Gold candidates from retained inputs. It validates source keys, currencies, amounts, rates, quantities, dates and foreign keys, then compares the candidate with the existing published outputs. The [data dictionary](DATA_DICTIONARY.md#monetary-field-inventory) enumerates each monetary column and its current/candidate type.

Foreign keys must have exactly the same Spark data type as their referenced primary key before membership or business joins run. Unique string keys `01` and `1` must never both match integer `1` through implicit conversion. Historical comparison also rejects changes to every non-money reader type, including keys, dates, counts and descriptive fields. The only additional permitted type conversions are the declared `discount_pct` and `margin_pct` Decimal outputs; their target types are checked, and their comparison stays in Decimal so binary floating-point conversion cannot hide a changed hundredth. A different intended key/type migration needs a separately reviewed contract, not an implicit cast.

The low-level `build_candidate` API is a context manager: use `with build_candidate(...) as (outputs, profiles):` and finish every schema lookup, comparison, fingerprint and candidate write inside that scope. It retains only its uniquely named session views until those operations finish, then cleans them up on success or failure. This matters because [Spark Connect resolves temporary SQL views lazily](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.SparkSession.sql.html), and [serverless uses Connect](https://docs.databricks.com/aws/en/compute/serverless/limitations). The higher-level dry-run and preparation functions manage this lifetime. Returning an unevaluated SQL DataFrame after dropping its views is not a valid serverless contract.

The batch candidate keeps existing business definitions:

- Cancelled orders recognize zero net revenue. Other supported statuses are Processing, Shipped, Completed and Returned.
- Only Approved returns reduce revenue; Pending and Rejected returns do not. Net order and product revenue retain the existing zero floor. Over-refunds remain visible in approved-refund amounts rather than disappearing from the evidence.
- Tax is retained but excluded from the project's sales-revenue definition. Payments are separate facts, not an assertion that every payment is settled cash.
- Daily `unique_customers` counts customers with order attempts, including cancellations. Store `unique_customers` counts customers with recognized orders. These existing names/grains are preserved for comparison; they are not interchangeable measures.
- Item net amounts round at item grain. Header discounts in the original generator round after aggregation. These paths can differ by cents; comparison evidence must explain the difference rather than forcing a false reconciliation.
- The historical CLV field remains a three-year run-rate baseline with a 30-day tenure floor, not a trained valuation model.

Streaming v2 shares the Decimal conversion policy but has its own [status and reconciliation contract](RETAIL_REALTIME_PARITY.md). Its event payload lacks refund/payment records. Pre-refund streaming revenue must not be labelled as refund-adjusted batch revenue.

## Precision, rounding and rejected inputs

| Contract | Policy and source justification |
| --- | --- |
| Currency | USD only. Orders/payments must explicitly contain `USD`; generated product, item, return and inventory amounts inherit that project currency. No foreign exchange logic is implemented. |
| Atomic amount | `DECIMAL(12,2)`, maximum `9,999,999,999.99`. The initial generator has 75,000 items, quantity at most 10 and price at most 999.99. Even their combined gross upper envelope is 749,992,500.00; adding the generator's 8% tax gives 809,991,900.00. Ten integer digits leave one digit beyond this nine-digit envelope. This is a source-code bound, **not an observed live maximum**. Profiles verify actual retained inputs before acceptance. |
| Aggregate amount | Explicit `DECIMAL(22,2)`, maximum `99,999,999,999,999,999,999.99`. Aggregates have twenty integer digits. All candidate outputs are explicitly cast and schema-checked; the code does not infer native correctness from classic Spark's implicit SUM widening. |
| Discount fraction | `DECIMAL(3,2)`, exact two-decimal fraction in `[0,1]`. The initial generator uses `[0,0.30]`; daily fixtures use 0.05. Fractions with additional nonzero decimal places are rejected, not silently rounded. `margin_pct` is a derived percentage, not currency. |
| Historical DOUBLE conversion | `CAST(value AS STRING)` records Spark's observed representation, then `TRY_CAST(... AS DECIMAL(38,18))` provides a decimal-only intermediate. Representations needing more than 18 effective fractional digits are rejected to prevent double rounding. Existing binary-float loss cannot be reversed. |
| Rounding | `ROUND(decimal, 2)` uses HALF_UP. Atomic inputs round once at conversion; derived item/order amounts and aggregate/CLV outputs round to cents at their documented grain. Subsequent arithmetic uses Decimal operands and typed zeroes. |
| Monetary means/AOV | `money_ratio_sql` divides an exact cent total by an integral count with a Decimal quotient and remainder, then rounds once: increment the whole-cent quotient only when twice the remainder reaches the count. Cent totals use `DECIMAL(22,0)`, divisors `DECIMAL(20,0)` and the divisible numerator widens to `DECIMAL(38,0)` before division. No BIGINT or binary-float monetary intermediate is used; the result remains `DECIMAL(22,2)`. |
| Null/invalid | Required atomic amounts reject NULL, NaN, infinity, negatives, malformed values and overflow. Price, gross order amount, unit price, line total and payment must remain positive after cent rounding. Zero cost, discount, tax, refund and inventory unit cost are permitted. Discounts cannot exceed gross order value. |
| Empty populations | Empty/all-cancelled daily AOV and empty executive revenue/AOV remain unknown where the legacy SQL is unknown. Customer/store no-order metrics retain their explicit zero policy. A NULL caused by a failed nonempty calculation is an error. |
| Overflow | Source-wide `row_count × maximum_amount` conservative bounds must fit the aggregate contract; order gross also accounts for the maximum 36.5 CLV multiplier. Unique keys and checked foreign keys prevent join multiplication. Derived monetary NULLs block comparison. No catch substitutes zero for an invalid nonempty amount. |

Databricks documents [TRY_CAST](https://docs.databricks.com/aws/en/sql/language-manual/functions/try_cast) as returning NULL for supported casts with malformed/overflowing inputs, [ROUND](https://docs.databricks.com/aws/en/sql/language-manual/functions/round) as HALF_UP, and a [SUM decimal return-type rule](https://docs.databricks.com/aws/en/sql/language-manual/functions/sum) that must be checked in the actual native environment. The local Spark tests validate local behavior only. Native checks must assert actual intermediate/output types and overflow behavior before accepting a migration.

The average correction (`RET-AUDIT-MONEY-002`) prevents an intermediate rounding error. [AVG returns `DECIMAL(p+4,s+4)` for Decimal input](https://docs.databricks.com/aws/en/sql/language-manual/functions/avg): 10,000 orders of 1.00 and 9,999 of 1.01 total 20,098.99, whose exact mean rounds to 1.00. Rounding the six-decimal AVG result again incorrectly returned 1.01. The shared ratio now serves candidate daily/customer/store/executive AOV, streaming AOV and optional App means. Its [PMOD operands are both Decimal](https://docs.databricks.com/aws/en/sql/language-manual/functions/pmod), preserving an exact remainder. NULL, zero/negative/fractional counts, negative or non-cent totals and overflow return NULL; the existing empty-population policies above remain explicit.

Existing candidate releases stay immutable. The changed module digests invalidate old preparation/no-change receipts, so reconstruct and compare a new complete historical generation before approving any native refresh. Do not update only future means or overwrite a pinned old output. Native tests must include half-cent boundaries and the declared aggregate limit under the actual runtime settings.

## Read-only historical dry-run

Notebook02 adds two optional widgets before publication or table writes:

- `money_migration_mode=off` is the unchanged daily default.
- `money_migration_mode=dry_run` requires an explicit `money_as_of_date=YYYY-MM-DD`. The notebook returns a JSON receipt and exits before `begin_publication` or any persistent mutation.

The same entry point is callable in an authorized notebook:

```python
from datetime import date
from retail_money_migration import run_money_dry_run

receipt = run_money_dry_run(spark, "workspace", date(2026, 12, 14))
```

Choose the fixed date to match the existing executive snapshot when comparing age-dependent fields. A different date remains visible as a key/date/CLV difference; it does not become an automatic pass.

The dry-run requires a completed `PUBLISHED` curation marker and only `CURATED` ingestion-manifest rows. It rejects duplicate manifest membership and any retained source row whose batch lacks a completed manifest entry. For all eleven relevant Bronze sources, the twelve existing comparison outputs, the manifest and publication table, it records both Delta table UUID and version, reads `versionAsOf`, then verifies the identities and heads again after materializing comparison statistics. It also rechecks the publication token/version. Any intervening writer, recreated table, incomplete publication or changed manifest invalidates the receipt. This depends on the existing cooperative curation publication protocol; individual Delta versions alone are not a cross-table transaction.

The receipt includes:

- Fixed date, contract version, publication identity/version, Spark version and exact transformation-module SHA-256 digests.
- Every pinned table ID/version and bounded source-batch row counts (maximum 1,000 groups per source).
- Source data types, invalid/rounded counts, maxima, conservative capacity bounds and output schemas.
- Per-output deterministic content evidence: null-preserving Spark JSON rows are individually SHA-256 hashed; sorted row digests are streamed into a final SHA-256 with exact type context and duplicate multiplicity. No original payload rows are collected. This adds a full scan/sort for every candidate output, and streamed client memory can include the largest partition; native cost/quota measurement is required. It is migration validation work, not an extra step in the active daily pipeline.
- Per-output key differences and per-column changed-row counts, including non-money counts/dates/categories. Monetary comparisons include absolute Decimal differences and invalid legacy conversions. A NULL difference sum is not proof of zero difference.
- A canonical JSON SHA-256 digest; `persistent_mutations=false` and `historical_precision_recovered=false`.

This reconstructs the **currently retained records at the pinned versions**. It does not recreate overwritten source events that Delta retention no longer contains, or invent original decimal cents from a DOUBLE. It compares the relevant eleven-source subset; the manifest's aggregate expected row total covers additional nonmonetary tables and is not falsely reconciled to this subset. Existing source-to-target quality checks remain a separate native acceptance prerequisite.

## Isolated preparation after native approval

After reviewing the receipt and resolving every unexplained difference, request approval for the exact source versions, code, isolated target catalog and native execution. The target catalog must already exist and be separately authorized; its name must be `retail_demo_candidate_<suffix>`, distinct from all source catalogs. The shared helper never creates a catalog.

```python
from retail_money_migration import prepare_money_candidate

# Read-only preparation plan; validates receipt/code/runtime/source versions,
# rebuilds the same candidate frames, and creates no persistent object.
plan = prepare_money_candidate(spark, receipt, "retail_demo_candidate_money")

# Execute only after explicit approval of this exact plan/reference.
# result = prepare_money_candidate(
#     spark, receipt, "retail_demo_candidate_money",
#     approval_reference="APPROVAL-REFERENCE-FOR-THIS-NATIVE-RUN", opt_in=True,
# )
```

`retail_candidate_materialization.py` writes only `retail_v2_candidates` in the isolated catalog. Candidate names include a deterministic plan digest. It rechecks receipt-bound output content before accepting any caller-supplied frames, writes an immutable PREPARED plan, verifies/reuses only identical outputs on retry, rechecks source heads, and writes COMPLETE last. Every persisted candidate/receipt must identify as a Delta table. It rejects unowned name collisions, schema/output omissions, same-schema substituted values, corrupt retries and changed source/code receipts. A partial failure leaves evidence and existing data intact; no cleanup/deletion is automatic. A lost acknowledgement can be recovered only by exact content verification. The separate `verify_materialized_candidate` verifies PREPARED, COMPLETE, every output, source IDs/heads and module digests; COMPLETE alone is insufficient.

No preparation step activates consumers. The optional [release lifecycle](CANDIDATE_RELEASE_LIFECYCLE.md) can publish completed candidates through an isolated head after approval; it changes no active schemas, aliases, jobs, schedules, sharing permissions, checkpoints or resource bindings. If the normal daily job advances a pinned input, obtain a fresh dry-run and approval; any scheduling coordination must be separately authorized.

## Reader acceptance, cutover and rollback

A live consumer cutover remains blocked until native history conversion, local-vs-native type checks, source-to-target reconciliation, approved discrepancies, incremental/retry tests and independent review all pass. The exact reader set is in the inventory below and in the [data dictionary](DATA_DICTIONARY.md#monetary-field-inventory).

1. Retain original tables, IDs, Delta versions, checkpoints and published-generation evidence. Confirm retention supports the entire agreed rollback window; do not reduce retention or run VACUUM for this migration.
2. Run native dry-run/preparation in the authorized isolated catalog. Reconcile keys, order counts, customer-grain differences, approved refunds, product review joins, per-item versus header rounding, daily totals, CLV dates and all monetary deltas. Explain each changed result before requesting cutover.
3. Generate the implemented [candidate consumer artifacts/adapters](CANDIDATE_CONSUMERS.md) from the selected release manifest. They use immutable version-pinned output relations and preserve explicit semantics. Review these artifacts without mutating the existing workspace assets; verify real warehouse Decimal metadata and browser strings, including cents above `2**53`.
4. Use `plan_money_refresh` and `apply_candidate_refresh` in the implemented [refresh/publication lifecycle](CANDIDATE_RELEASE_LIFECYCLE.md) for successive source version intervals. The runner reconstructs retained history, verifies immutable outputs and conditionally advances one isolated release head. Unchanged source/contract/date produces no duplicate release. Validate real incremental/retry behavior and operating cost before approving native cadence; the active eight-task workflow remains unchanged.
5. Approve explicit consumer bindings as a separate live change. Do not combine the batch and streaming cutovers or relabel streaming revenue without its distinct reconciliation.
6. If acceptance fails, leave all active readers on legacy tables. The implemented `plan_candidate_rollback` / `publish_candidate_release` path can select an earlier recorded head version after full immutable-content checks and separate approval. Restore any separately deployed consumer configuration from its saved binding. Preserve candidate/orphan tables and receipts; never overwrite newer data, roll back tables in place, or reset checkpoints.

The repository reader fixes are compatible with both legacy and candidate outputs: RESULTS_DASHBOARD no longer casts revenue/AOV to DOUBLE; assistant monetary values retain Decimal; null executive totals render unavailable; App currency strings render through integer cents. Nonmonetary percentages/latencies retain their numeric rendering. AI/BI native Decimal rendering and live Genie behavior remain native acceptance requirements. The model's activity/recency features contain no money; no new floating money feature is introduced.

## Local evidence and remaining requirements

Generated tests exercise fractional values, HALF_UP ties, overflow, negative/null/nonfinite inputs, rate precision, duplicate keys, unmatched foreign keys, quantity/currency/status rejection, all twelve Silver/Gold outputs, empty and all-cancelled populations, approved/pending/rejected returns, over-refund floors, review join multiplicity, aggregate capacity, null-safe comparison keys and exact Python/JavaScript currency formatting. Receipt mutation, runtime/code change, recreated-source identity and version-change tests fail before preparation. Shared candidate tests cover plan collisions, partial writes, immutable retries, corrupt candidates and lost acknowledgements. Executed JavaScript uses test doubles; real browser and live App acceptance remain blocked.

The continuation audit additionally reproduced and fixed implicit key/type coercion: the original comparison treated string `01` and integer `1` as unchanged, and a mixed-type customer join attributed the same 27.00 revenue to two unique customers. Seven new generated Spark regressions cover those failures, the three explicitly allowed ratio conversions and exact large-margin comparison. Positive/negative zero, leading zeros and scientific notation were also compared with the driver oracle; tested valid representations agreed numerically. Fractional string quantities were correctly rejected and were not classified as a defect.

The later average regressions execute the actual candidate and optional App SQL, compare exact rational oracles for odd/even counts and large cent totals, and cover NULL/zero/invalid denominators. Local tests exercise ANSI and decimal precision-loss settings independently. These generated checks establish the corrected arithmetic locally; they do not certify a migrated workspace release.

The [validation report](../VALIDATION_REPORT.md) records final commands/counts and CI for the tested source revision. Native source profiles, actual historical differences, current Delta retention, stored schemas, deployment resource state, live dashboard/Genie/App behavior and approved preparation/cutover are **not supplied by local tests**. No native migration has been executed.

The prior runbook deferred a future publisher/reader release. That repository gap is now closed by the [implemented lifecycle and optional runner](CANDIDATE_RELEASE_LIFECYCLE.md), including source-frontier fencing, lost-acknowledgement recovery, repeated refresh and historical rollback. The remaining unexecuted steps require actual authorized native access or live-change approval.
