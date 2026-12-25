"""Publication generation and manifest membership for Retail curation."""

from dataclasses import dataclass
from datetime import date
import re

GROUP = "retail_silver_gold"
MAX_CURATION_BATCHES = 1000


@dataclass(frozen=True)
class Publication:
    publication_id: str
    status: str
    published_version: str | None
    candidate_batch_ids: tuple[str, ...] | None
    candidate_version: str | None = None


def validate_table_identifier(table):
    if (not isinstance(table, str)
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){0,2}", table)):
        raise ValueError("Invalid curation table identifier.")


def _token(value):
    return isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value) is not None


def read_publication(spark, table):
    validate_table_identifier(table)
    columns = spark.table(table).columns
    batch_field = "candidate_batch_ids" if "candidate_batch_ids" in columns else "CAST(NULL AS ARRAY<STRING>)"
    rows = spark.sql(f"""
    SELECT publication_id, status, published_version, candidate_version, {batch_field} AS batch_ids
    FROM {table} WHERE dataset_group = :group LIMIT 2
    """, args={"group": GROUP}).collect()
    if len(rows) > 1:
        raise RuntimeError("Conflicting Retail curation publication markers.")
    if not rows:
        return None
    row = rows[0]
    if (not _token(row.publication_id)
            or not isinstance(row.status, str)
            or row.status not in {"TRANSFORMING", "VERIFYING", "PUBLISHED"}
            or not _token(row.candidate_version)
            or (row.published_version is not None and not _token(row.published_version))):
        raise RuntimeError("Invalid Retail curation publication metadata.")
    batches = validated_batch_ids(row.batch_ids) if row.batch_ids is not None else None
    if row.status == "PUBLISHED" and row.published_version != row.candidate_version:
        raise RuntimeError("Published Retail transformation version is inconsistent.")
    return Publication(row.publication_id, row.status, row.published_version, batches, row.candidate_version)


def published_frame(spark, table, statement, row_limit=1000, *, expected_publication=None):
    """Materialize a bounded notebook result within one cooperative publication.

    Collect before the second marker read: returning a lazy source DataFrame
    would defer execution until after the publication check. This guard requires
    every curation writer to use the existing publication protocol.
    """
    if type(row_limit) is not int or not 1 <= row_limit <= 1000:
        raise ValueError("Notebook result limit must be between 1 and 1000.")
    before = read_publication(spark, table)
    if before is None or before.status != "PUBLISHED":
        raise RuntimeError("Retail notebook requires a completed curation publication.")
    if expected_publication is not None and before.publication_id != expected_publication:
        raise RuntimeError("Curation changed since the dashboard pinned its scores. Rerun the churn risk cell.")
    frame = spark.sql(statement)
    rows = frame.limit(row_limit + 1).collect()
    if len(rows) > row_limit:
        raise RuntimeError("Retail notebook result exceeds its display budget; narrow the query.")
    if read_publication(spark, table) != before:
        raise RuntimeError("Curation publication changed while reading notebook results.")
    return spark.createDataFrame(rows, schema=frame.schema)


def validated_batch_ids(batches):
    if not isinstance(batches, (list, tuple, set, frozenset)):
        raise ValueError("Expected an explicit collection of ingestion batch IDs.")
    if len(batches) > MAX_CURATION_BATCHES:
        raise ValueError("Ingestion manifest exceeds the curation batch budget.")
    values = list(batches)
    if any(not isinstance(batch, str) or not re.fullmatch(r"snapshot_v1|(?:daily_|expanded_v1_)[0-9]{8}", batch) for batch in values):
        raise ValueError("Unexpected ingestion manifest batch ID.")
    for batch in values:
        if batch != "snapshot_v1":
            stamp = batch[-8:]
            try:
                date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:]))
            except ValueError as error:
                raise ValueError("Invalid ingestion manifest calendar date.") from error
    if len(set(values)) != len(values):
        raise ValueError("Duplicate ingestion manifest batch ID.")
    return tuple(sorted(values))


def begin_publication(spark, table, generation, version, batches, previous):
    validate_table_identifier(table)
    batch_ids = validated_batch_ids(batches)
    if not _token(generation) or not _token(version):
        raise ValueError("Candidate generation and transformation version are required.")
    if previous is not None and generation == previous.publication_id:
        raise ValueError("Candidate generation must differ from the predecessor.")
    if "candidate_batch_ids" not in spark.table(table).columns:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (candidate_batch_ids ARRAY<STRING>)")
    literals = ", ".join(f"'{batch}'" for batch in batch_ids)
    predecessor_batches = previous.candidate_batch_ids if previous is not None else None
    predecessor_batch_sql = ("CAST(NULL AS ARRAY<STRING>)" if predecessor_batches is None else
                             "CAST(array(" + ", ".join(f"'{batch}'" for batch in validated_batch_ids(predecessor_batches))
                             + ") AS ARRAY<STRING>)")
    spark.sql(f"""
    MERGE INTO {table} t USING (
      SELECT :group AS dataset_group, :generation AS publication_id, :version AS candidate_version,
             CAST(array({literals}) AS ARRAY<STRING>) AS candidate_batch_ids
    ) s ON t.dataset_group = s.dataset_group
    WHEN MATCHED AND t.publication_id = :previous AND t.status = :previous_status
         AND t.candidate_version = :previous_candidate_version
         AND t.published_version <=> :previous_published_version
         AND sort_array(t.candidate_batch_ids) <=> {predecessor_batch_sql} THEN UPDATE SET
      publication_id = s.publication_id, candidate_version = s.candidate_version,
      candidate_batch_ids = s.candidate_batch_ids, status = 'TRANSFORMING', started_at = current_timestamp()
    WHEN NOT MATCHED AND :previous IS NULL THEN INSERT
      (dataset_group, publication_id, candidate_version, status, started_at, candidate_batch_ids)
    VALUES (s.dataset_group, s.publication_id, s.candidate_version, 'TRANSFORMING', current_timestamp(), s.candidate_batch_ids)
    """, args={"group": GROUP, "generation": generation, "version": version,
               "previous": previous.publication_id if previous else None,
               "previous_status": previous.status if previous else None,
               "previous_candidate_version": previous.candidate_version if previous else None,
               "previous_published_version": previous.published_version if previous else None})
    active = read_publication(spark, table)
    if (active is None or active.publication_id != generation or active.status != "TRANSFORMING"
            or active.candidate_version != version or active.candidate_batch_ids != batch_ids):
        raise RuntimeError("Curation publication changed before transformation began.")


def quality_candidate(spark, table):
    candidate = read_publication(spark, table)
    if candidate is None or candidate.status == "PUBLISHED":
        return None
    if candidate.status != "VERIFYING" or candidate.candidate_batch_ids is None or not candidate.candidate_version:
        raise RuntimeError("Curation must finish with a manifest-bound candidate before publication.")
    return candidate


def publish_quality_candidate(spark, table, manifest, candidate):
    validate_table_identifier(table)
    validate_table_identifier(manifest)
    if read_publication(spark, table) != candidate:
        raise RuntimeError("Curation publication changed while quality checks were running.")
    if candidate.status != "VERIFYING":
        raise RuntimeError("Quality publication requires a VERIFYING candidate.")
    if not candidate.candidate_version or candidate.candidate_batch_ids is None:
        raise RuntimeError("Quality publication requires an exact candidate version and batch set.")
    batches = validated_batch_ids(candidate.candidate_batch_ids)
    literals = ", ".join(f"'{batch}'" for batch in batches)
    fence = f"""dataset_group = :group AND publication_id = :id AND status = 'VERIFYING'
      AND candidate_version = :version
      AND sort_array(candidate_batch_ids) = CAST(array({literals}) AS ARRAY<STRING>)"""
    args = {"group": GROUP, "id": candidate.publication_id, "version": candidate.candidate_version}
    # A duplicate manifest row must never masquerade as one completed batch.
    invalid = spark.sql(f"""
    SELECT COUNT(*) AS n FROM (
      SELECT p.batch_id FROM (
        SELECT explode(candidate_batch_ids) AS batch_id FROM {table} WHERE {fence}
      ) p LEFT JOIN {manifest} m ON m.batch_id = p.batch_id
      GROUP BY p.batch_id
      HAVING COUNT(m.batch_id) <> 1
         OR COUNT_IF(m.status IN ('TRANSFORMED', 'CURATED')) <> 1
    ) invalid_batches
    """, args=args).first().n
    if type(invalid) is not int or invalid < 0:
        raise RuntimeError("Invalid manifest validation count.")
    if invalid:
        raise RuntimeError("Curation candidate has duplicate or unpublished manifest batches.")
    spark.sql(f"""
    MERGE INTO {manifest} m USING (
      SELECT explode(candidate_batch_ids) AS batch_id
      FROM {table}
      WHERE {fence}
    ) p ON m.batch_id = p.batch_id
    WHEN MATCHED AND m.status = 'TRANSFORMED' THEN UPDATE SET
      status = 'CURATED', curated_completed_at = current_timestamp()
    """, args=args)
    remaining = spark.sql(f"""
    SELECT COUNT(*) AS n FROM (
      SELECT p.batch_id FROM (
        SELECT explode(candidate_batch_ids) AS batch_id FROM {table}
        WHERE {fence}
      ) p LEFT JOIN {manifest} m ON m.batch_id = p.batch_id
      GROUP BY p.batch_id
      HAVING COUNT(m.batch_id) <> 1 OR COUNT_IF(m.status = 'CURATED') <> 1
    ) invalid_batches
    """, args=args).first().n
    if type(remaining) is not int or remaining < 0:
        raise RuntimeError("Invalid remaining manifest batch count.")
    if remaining:
        raise RuntimeError("Curation candidate still has unpublished manifest batches.")
    spark.sql(f"""
    UPDATE {table}
    SET published_version = candidate_version, status = 'PUBLISHED', published_at = current_timestamp()
    WHERE {fence}
    """, args=args)
    current = read_publication(spark, table)
    if (current is None or current.publication_id != candidate.publication_id or current.status != "PUBLISHED"
            or current.candidate_version != candidate.candidate_version
            or current.published_version != candidate.candidate_version
            or current.candidate_batch_ids != candidate.candidate_batch_ids):
        raise RuntimeError("Curation publication changed before it could be committed.")
