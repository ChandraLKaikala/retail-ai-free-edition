# Retail AI validation report — December 14, 2026

## Result and reproducibility boundary

Final local validation of correction commit `5c10768f5b9c170ffa8e179d011611b39c2a79c7` passed **392 distinct test cases**: 328 in the main pytest collection, 60 release/workflow helper tests and four generated-data Delta-RS tests. The main suite also passed 37 pytest subtests, reported separately. Final executed cases: **392 passed, 0 failed, 0 skipped**. This count excludes baseline/repeated attempts and static scans. It is not a native Databricks result.

Baseline `81aa33572209a1119f5e50853b2259682cdba29a` had 298 pytest cases and 37 subtests pass. New regression cases reproduced confirmed gaps before the corrections. All intermediate failures are retained below. The native bundle-validation command was attempted and blocked at authentication; no job, pipeline, SQL warehouse, App, model registration or workspace test ran.

## Environment and exact commands

Commands ran from the repository root on local Linux, Python 3.12.16. The shared audit environment used pytest 9.0.3, PyYAML 6.0.3, PySpark 3.5.8, pandas 2.3.3 and scikit-learn 1.7.2. These are the audit execution packages, not a verified installed Databricks runtime. Java supported the two local Spark tests. Native runtime versions, Delta transaction versions and actual managed dependencies remain unknown. Executed commands and exit codes are also recorded in the linked JSON receipts.

```bash
SPARK_LOCAL_IP=127.0.0.1 /workspace/scratch/643f3d67d927/audit-venv/bin/python -m pytest -q --basetemp=/workspace/scratch/643f3d67d927/retail-test-temp --junitxml=docs/audit/2026-12-14/final-pytest.xml
/workspace/scratch/643f3d67d927/audit-venv/bin/python .github/test_databricks_release_check.py
/workspace/scratch/643f3d67d927/audit-venv/bin/python .github/test_databricks_schedule_status.py
/workspace/scratch/643f3d67d927/audit-venv/bin/python .github/test_databricks_cli_installer.py
/workspace/scratch/643f3d67d927/audit-venv/bin/python .github/test_databricks_release_summary.py
/workspace/scratch/643f3d67d927/audit-venv/bin/python .github/test_workflow_access.py
/workspace/scratch/643f3d67d927/delta-audit-venv/bin/python .github/test_delta_release_acceptance.py
```

| Final execution | Exit | Passed | Failed / skipped | Evidence |
| --- | --- | ---: | --- | --- |
| Main pytest collection | 0 | 328, plus 37 subtests | 0 / 0 | [Log](docs/audit/2026-12-14/final-pytest.log), [JUnit](docs/audit/2026-12-14/final-pytest.xml), [command/environment](docs/audit/2026-12-14/final-test-command.json); 14.02s pytest, 14.51s outer elapsed |
| Release resource guard | 0 | 33 | 0 / 0 | [Root receipts](docs/audit/2026-12-14/root-receipts.json), including exact helper digest and reproduction |
| Schedule reconciliation | 0 | 13 | 0 / 0 | Root receipts; mocked API state |
| CLI installer | 0 | 1 | 0 / 0 | Root receipts; local loopback HTTPS fixture, not a live download/deployment |
| Release summary | 0 | 2 | 0 / 0 | Root receipts |
| Workflow authorization | 0 | 11 | 0 / 0 | Root receipts |
| Delta-RS acceptance | 0 | 4 | 0 / 0 | Root receipts; generated temporary Delta tables, no Databricks |

The main collection covers SQL/AST contracts, deterministic synthetic inputs, manifest replay, partial failures, bounded queries, key/grain correctness, source revision lineage, scoring publication, release recovery, privacy-safe failures and application rendering/allowlists. Many tests use SQLite or mocks; passing them does not establish Spark analyzer, Unity Catalog or native transaction semantics. Two new tests execute actual local Spark: batch Gold cancellation/refund behavior and materialized reader stability after the source view changes. The latter verifies that display consumes the captured rows. If PySpark is absent in CI, those two tests explicitly skip; such a future run must report that separately.

## Failure history retained

| Attempt | Exit and observed outcome | Resolution / interpretation |
| --- | --- | --- |
| [Baseline](docs/audit/2026-12-14/baseline-test-command.json) | 0; 298 passed, 37 subtests | Existing suite did not cover the new defects |
| [New regressions against baseline](docs/audit/2026-12-14/regression-before-command.json) | 1; 19 failed, 5 passed | Seven failures were import failures for the new helper, supported by the separately reviewed absence of reader guards. Do not call all 19 distinct runtime bugs |
| [Initial corrected suite](docs/audit/2026-12-14/post-correction-command.json) | 1; 5 failed, 316 passed, 37 subtests | Existing fixtures omitted the newly required severity/publication dependencies; fixtures were extended, assertions retained |
| [Second corrected suite](docs/audit/2026-12-14/post-correction-v2-test-command.json) | 1; 1 failed, 325 passed, 37 subtests | New test supplied `CAT` where the actual notebook uses `CATALOG`; fixture corrected |
| [First local Spark-inclusive suite](docs/audit/2026-12-14/post-correction-v3-test-command.json) | 1; 1 failed, 327 passed, 37 subtests | New fixture omitted required `customer_id`; fixture corrected. Its output was renamed from `final-*` to `post-correction-v3-*` to preserve the failed attempt; command text remains the actual invocation |
| [Final corrected suite](docs/audit/2026-12-14/final-test-command.json) | 0; 328 passed, 37 subtests | No remaining failure in executed scope |

## Static, dependency, security and configuration validation

[Static receipt](docs/audit/2026-12-14/static-validation.json) records 76 Python AST parses, five YAML parses, two JSON parses, three `bash -n` checks and `git diff --check`: **87 checks passed** on the tested code tree. The existing serverless/source-contract validators also run in pytest. No independent claim of full SQL compilation, notebook cell execution, browser UI interaction or measured Spark-plan optimization is made.

The root reviewer ran Gitleaks 8.30.1 against all reachable Git refs and the current checkout using `--redact=100`: both exit 0, zero findings. The exact commands and scanner archive SHA-256 are in [root receipts](docs/audit/2026-12-14/root-receipts.json). This does not include unreachable deleted Git objects, workspace secrets or externally managed Apps. No credentials were found requiring rotation. If later evidence reveals a credential, revoke it at its issuer, replace the consuming secret, verify accesses, and separately approve history remediation; never paste the value into an issue.

`pip-audit` reported zero known advisories in the locked App's 20 packages, the content-identical six-package Delta acceptance lock, the 45-package shared test environment and the two direct managed-runtime pins. Hash equality is explicitly recorded for the reused Delta-lock scan. The runtime pin check uses `--no-deps`, so it does not establish full managed-runtime compatibility or vulnerability coverage. The reports preserve those warnings and contain no invented advisory results.

Offline Databricks CLI 1.30.0 JSON Schema validation passed for composed `dev` and `free` configurations. Base resources, included resources and target overrides were merged before checking; initially validating isolated overrides produced invalid missing-inherited-field errors. The schema was not changed to suppress errors. This is separate from actual bundle validation:

```bash
/workspace/scratch/643f3d67d927/audit_evidence/tmp/databricks-cli.mbnylF/databricks bundle validate -t free -o json
```

The actual command exited 1 because default authentication could not be configured. [Retail-only output](docs/audit/2026-12-14/bundle-validate.json) preserves the error. Consequently substitutions, native bundle plan, bound resource IDs and deployment source revision are BLOCKED. No deployment plan was fabricated.

## Final artifact checks

The initial artifact check exposed CSV CRLF formatting and trailing spaces in generated failure traces, plus an incorrect assumption that pytest subtests appear as separate JUnit elements. Saved CSV uses LF and generated logs/XML have trailing whitespace normalized; commands, errors and counts are retained. The final XML contains 328 testcase elements and reports 365 total including 37 subtests. These artifact-format corrections do not change test outcomes or implementation. The baseline ledger is reconciled against Git blobs/digests; added artifacts are accounted for separately, and raw JUnit entries receive structured review rather than an invented word-by-word review claim.

## Native and empirical work still required

| Scope | Status | Exact prerequisite and acceptance evidence |
| --- | --- | --- |
| Current job/pipeline IDs, eight tasks, 22:00 Chicago schedule, target ownership | BLOCKED | Administrator enables read-only connector or supplies approved read-only CLI auth; fetch job/pipeline/bundle state and compare to checklist |
| Full notebook order, clean-session imports and runtime dependency compatibility | BLOCKED | Authorized isolated synthetic catalog/Volume, pinned managed environment; execute exact Git tree with saved notebook digests |
| Native AvailableNow versus Lakeflow parity | BLOCKED | Same generated records, closed interval, independent authorized state; include duplicate/revised/cancelled/late/null/schema-drift input, restart and partial-write replay; preserve existing checkpoints |
| Native score/release and curation concurrency | BLOCKED | Isolated namespace; native lost-acknowledgement, stale-writer, partial-publish, load/artifact and rollback probes with Delta versions and MLflow identities |
| Decimal/cancellation migrations | BLOCKED | Explicit approval and staged retained-history reconciliation; proposed design in rollback and remediation reports |
| SQL warehouse queries, dashboard and Genie answer contracts | BLOCKED | Read-only live permissions plus independently managed asset export; compare all six datasets and example answers without altering sharing |
| App auth, sharing, service-principal grants and live query limits | BLOCKED | Read-only App/resource inventory; native permission-denial and concurrent-user checks in approved isolated deployment |
| Browser UI interaction / device layout | NOT TESTED | Offline rendering-security tests passed; live browser behavior was not exercised |
| Job duration, memory, Spark plans, state/storage growth, shared quotas | NOT TESTED | Native metrics across representative executions; baseline and corrected comparable runs |
| Production data/provider or clinical tests | NOT APPLICABLE | Retail uses generated synthetic data; no provider processing was attempted |

The audit source ledger and exact notebook-cell inventory account for all baseline files. An independent second-pass reviewer will produce a separate receipt; until that receipt exists, the primary review does not label the second pass complete. A final external Git inventory records the final report commit and all file hashes without attempting to embed a self-referential commit hash in these reports.
