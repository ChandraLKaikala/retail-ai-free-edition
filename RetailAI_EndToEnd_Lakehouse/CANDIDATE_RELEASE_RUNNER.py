# Databricks notebook source
# MAGIC %md
# MAGIC # Retail v2 candidate refresh, publication and rollback
# MAGIC
# MAGIC Optional operator entry point; it is not part of the eight-task workflow.
# MAGIC The default operation produces a read-only plan. Native execution requires
# MAGIC an already authorized isolated catalog and separate operator approval.
# MAGIC No action here changes active v1 readers, checkpoints, schedules or resources.
# MAGIC Save the returned review/head receipt before approving the next step.

# COMMAND ----------

import json
from datetime import date, datetime

from retail_candidate_refresh import plan_money_refresh, plan_stream_refresh, apply_candidate_refresh
from retail_candidate_release import plan_candidate_rollback, publish_candidate_release, resolve_candidate_release

spark.conf.set("spark.sql.session.timeZone", "UTC")
dbutils.widgets.dropdown("operation", "plan_money", ["plan_money", "plan_stream", "apply_refresh", "plan_rollback", "apply_release", "resolve"])
dbutils.widgets.text("source_catalog", "workspace")
dbutils.widgets.text("candidate_catalog", "retail_demo_candidate_review")
dbutils.widgets.dropdown("candidate_kind", "money", ["money", "stream"])
dbutils.widgets.text("as_of_date", "")
dbutils.widgets.text("window_start_utc", "")
dbutils.widgets.text("window_end_utc", "")
dbutils.widgets.text("as_of_utc", "")
dbutils.widgets.text("reviewed_git_sha", "")
dbutils.widgets.text("review_json", "")
dbutils.widgets.text("approval_reference", "")
dbutils.widgets.dropdown("execute_approved_native_operation", "false", ["false", "true"])

# COMMAND ----------

operation = dbutils.widgets.get("operation")
source_catalog = dbutils.widgets.get("source_catalog").strip()
candidate_catalog = dbutils.widgets.get("candidate_catalog").strip()
kind = dbutils.widgets.get("candidate_kind")
execute = dbutils.widgets.get("execute_approved_native_operation") == "true"
approval = dbutils.widgets.get("approval_reference").strip() or None
review_text = dbutils.widgets.get("review_json")
if len(review_text.encode("utf-8")) > 2_000_000:
    raise ValueError("Review JSON exceeds the bounded metadata budget")

if operation == "plan_money":
    result = plan_money_refresh(spark, source_catalog, candidate_catalog, date.fromisoformat(dbutils.widgets.get("as_of_date")))
elif operation == "plan_stream":
    result = plan_stream_refresh(spark, source_catalog, candidate_catalog,
        datetime.fromisoformat(dbutils.widgets.get("window_start_utc")),
        datetime.fromisoformat(dbutils.widgets.get("window_end_utc")),
        datetime.fromisoformat(dbutils.widgets.get("as_of_utc")), dbutils.widgets.get("reviewed_git_sha").strip())
elif operation == "apply_refresh":
    result = apply_candidate_refresh(spark, json.loads(review_text), approval_reference=approval, opt_in=execute)
elif operation == "plan_rollback":
    result = plan_candidate_rollback(spark, candidate_catalog, kind, json.loads(review_text))
elif operation == "apply_release":
    reviewed = json.loads(review_text)
    if execute:
        result = publish_candidate_release(spark, reviewed, approval_reference=approval, opt_in=True)
    else:
        result = {"status": "DRY_RUN", "review": reviewed, "persistent_mutations": False}
elif operation == "resolve":
    result = resolve_candidate_release(spark, candidate_catalog, kind)
else:
    raise ValueError("Unknown candidate operation")

# COMMAND ----------

# Receipts contain identities, schemas, counts and digests, never source rows.
print(json.dumps(result, sort_keys=True, indent=2))
