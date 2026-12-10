"""Publication generation and manifest membership for Retail curation."""

from dataclasses import dataclass
import re

GROUP = "retail_silver_gold"


@dataclass(frozen=True)
class Publication:
    publication_id: str
    status: str
    published_version: str | None
    candidate_batch_ids: tuple[str, ...] | None


def read_publication(spark, table):
    columns = spark.table(table).columns
    batch_field = "candidate_batch_ids" if "candidate_batch_ids" in columns else "CAST(NULL AS ARRAY<STRING>)"
    rows = spark.sql(f"""
    SELECT publication_id, status, published_version, {batch_field} AS batch_ids
    FROM {table} WHERE dataset_group = :group LIMIT 2
    """, args={"group": GROUP}).collect()
    if len(rows) > 1:
        raise RuntimeError("Conflicting Retail curation publication markers.")
    if not rows:
        return None
    row = rows[0]
    batches = tuple(sorted(row.batch_ids)) if row.batch_ids is not None else None
    return Publication(row.publication_id, row.status, row.published_version, batches)


def begin_publication(spark, table, generation, version, batches, previous):
    if "candidate_batch_ids" not in spark.table(table).columns:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (candidate_batch_ids ARRAY<STRING>)")
    batch_ids = sorted(set(batches))
    if any(not re.fullmatch(r"snapshot_v1|(?:daily_|expanded_v1_)[0-9]{8}", batch) for batch in batch_ids):
        raise ValueError("Unexpected ingestion manifest batch ID.")
    literals = ", ".join(f"'{batch}'" for batch in batch_ids)
    spark.sql(f"""
    MERGE INTO {table} t USING (
      SELECT :group AS dataset_group, :generation AS publication_id, :version AS candidate_version,
             CAST(array({literals}) AS ARRAY<STRING>) AS candidate_batch_ids
    ) s ON t.dataset_group = s.dataset_group
    WHEN MATCHED AND t.publication_id = :previous THEN UPDATE SET
      publication_id = s.publication_id, candidate_version = s.candidate_version,
      candidate_batch_ids = s.candidate_batch_ids, status = 'TRANSFORMING', started_at = current_timestamp()
    WHEN NOT MATCHED AND :previous IS NULL THEN INSERT
      (dataset_group, publication_id, candidate_version, status, started_at, candidate_batch_ids)
    VALUES (s.dataset_group, s.publication_id, s.candidate_version, 'TRANSFORMING', current_timestamp(), s.candidate_batch_ids)
    """, args={"group": GROUP, "generation": generation, "version": version,
               "previous": previous.publication_id if previous else None})
    active = read_publication(spark, table)
    if active is None or active.publication_id != generation or active.status != "TRANSFORMING":
        raise RuntimeError("Curation publication changed before transformation began.")


def quality_candidate(spark, table):
    candidate = read_publication(spark, table)
    if candidate is None or candidate.status == "PUBLISHED":
        return None
    if candidate.status != "VERIFYING" or candidate.candidate_batch_ids is None:
        raise RuntimeError("Curation must finish with a manifest-bound candidate before publication.")
    return candidate


def publish_quality_candidate(spark, table, manifest, candidate):
    if read_publication(spark, table) != candidate:
        raise RuntimeError("Curation publication changed while quality checks were running.")
    args = {"group": GROUP, "id": candidate.publication_id}
    spark.sql(f"""
    MERGE INTO {manifest} m USING (
      SELECT explode(candidate_batch_ids) AS batch_id
      FROM {table}
      WHERE dataset_group = :group AND publication_id = :id AND status = 'VERIFYING'
    ) p ON m.batch_id = p.batch_id
    WHEN MATCHED AND m.status = 'TRANSFORMED' THEN UPDATE SET
      status = 'CURATED', curated_completed_at = current_timestamp()
    """, args=args)
    remaining = spark.sql(f"""
    SELECT COUNT(*) AS n FROM (
      SELECT explode(candidate_batch_ids) AS batch_id FROM {table}
      WHERE dataset_group = :group AND publication_id = :id AND status = 'VERIFYING'
    ) p LEFT JOIN {manifest} m ON m.batch_id = p.batch_id
    WHERE m.status IS NULL OR m.status <> 'CURATED'
    """, args=args).first().n
    if remaining:
        raise RuntimeError("Curation candidate still has unpublished manifest batches.")
    spark.sql(f"""
    UPDATE {table}
    SET published_version = candidate_version, status = 'PUBLISHED', published_at = current_timestamp()
    WHERE dataset_group = :group AND publication_id = :id AND status = 'VERIFYING'
    """, args=args)
    current = read_publication(spark, table)
    if current is None or current.publication_id != candidate.publication_id or current.status != "PUBLISHED":
        raise RuntimeError("Curation publication changed before it could be committed.")
