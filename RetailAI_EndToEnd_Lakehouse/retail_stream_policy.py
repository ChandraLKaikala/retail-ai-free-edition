"""Read the committed Spark text file-source checkpoint for maintenance."""

from datetime import date, datetime, timezone
import json
import re
from pathlib import PurePosixPath
from urllib.parse import unquote, urlsplit


MAX_SOURCE_RECEIPTS = 100_000
MAX_SPARK_LOG_INDEX = 2**63 - 1


def stream_workflow_id(value):
    if value == "":
        return ""
    if (not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", value)
            or int(value) > MAX_SPARK_LOG_INDEX):
        raise ValueError("Invalid Retail stream workflow run ID")
    return value


def landing_recovery_date(mode, token, today):
    if mode == "false":
        return None
    if mode != "true" or not isinstance(token, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", token):
        raise ValueError("Invalid Retail landing recovery mode or business date")
    try:
        through = date.fromisoformat(token)
    except ValueError:
        raise ValueError("Invalid Retail landing recovery business date") from None
    if through > today:
        raise ValueError("Retail landing recovery cannot use a future business date")
    return through


def checkpoint_object(line):
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key in checkpoint receipt.")
            result[key] = value
        return result

    try:
        value = json.loads(line, object_pairs_hook=unique_pairs)
        # Validate ignored metadata too before certifying checkpoint evidence.
        # This also rejects finite JSON exponents that overflow Python float.
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise ValueError("Invalid or ambiguous checkpoint JSON.") from error
    if not isinstance(value, dict):
        raise ValueError("Checkpoint JSON must be an object.")
    return value


def checkpoint_lines(content):
    lines = content.splitlines()
    if not lines or lines[0] != "v1":
        raise ValueError("Unsupported Spark checkpoint log version.")
    return lines[1:]


def committed_source_offset(content):
    lines = checkpoint_lines(content)
    if len(lines) != 2:
        raise ValueError("Expected exactly one file-source offset.")
    # Spark writes offset-sequence metadata ahead of the source offset.
    metadata = checkpoint_object(lines[0])
    for field in ("batchTimestampMs", "batchWatermarkMs"):
        if field not in metadata:
            continue
        value = metadata[field]
        # Spark emits signed long milliseconds. Preserve older normalized
        # receipts that serialize an exactly representable integer as a float.
        if not ((type(value) is int and 0 <= value <= MAX_SPARK_LOG_INDEX)
                or (type(value) is float and 0 <= value < 2**53 and value.is_integer())):
            raise ValueError("Invalid Spark offset-sequence timestamp.")
    if "conf" in metadata and not isinstance(metadata["conf"], dict):
        raise ValueError("Invalid Spark offset-sequence configuration.")
    offset = checkpoint_object(lines[1]).get("logOffset")
    if type(offset) is not int or not 0 <= offset <= MAX_SPARK_LOG_INDEX:
        raise ValueError("No committed file-source offset is available.")
    return offset


def certified_checkpoint_end(commits, offsets):
    """Require canonical file identities and an exact terminal offset."""
    def numeric_logs(files):
        logs = {}
        for file in files:
            name = file.name
            stem = name.rstrip("/")
            if not stem.isascii() or not stem.isdecimal():
                continue
            is_directory = getattr(file, "isDir", None)
            if stem != name or (callable(is_directory) and is_directory()):
                raise ValueError("Checkpoint log identity refers to a directory.")
            if len(name) > 19 or (len(name) > 1 and name.startswith("0")):
                raise ValueError("Ambiguous numeric checkpoint log identity.")
            index = int(name)
            if index > MAX_SPARK_LOG_INDEX or index in logs:
                raise ValueError("Ambiguous numeric checkpoint log identity.")
            logs[index] = file
        return logs

    committed = numeric_logs(commits)
    pending = numeric_logs(offsets)
    if not committed or not pending or max(committed) != max(pending):
        raise ValueError("Checkpoint lacks a matching terminal commit and offset.")
    return committed[max(committed)]


def receipt_time(value):
    if not isinstance(value, datetime):
        return None
    # Naive values are supported only for legacy callers already using UTC.
    # The managed reader preserves an explicit SQL offset across collection.
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def verified_stream_attempt(attempts, generation, *, now=None):
    """Certify one current, completed attempt for the inspected checkpoint."""
    if (not isinstance(generation, str) or not re.fullmatch(r"[0-9a-f]{32}", generation)
            or not 1 <= len(attempts) <= 2):
        return False
    observation_time = receipt_time(now) if now is not None else datetime.now(timezone.utc)
    latest = attempts[0]
    started = receipt_time(latest.started_at)
    finished = receipt_time(latest.finished_at)
    if (latest.status != "SUCCEEDED" or latest.checkpoint_id != generation
            or not isinstance(latest.invocation_id, str)
            or not re.fullmatch(r"[0-9a-f]{32}", latest.invocation_id)
            or started is None or finished is None or observation_time is None
            or not started <= finished <= observation_time
            or receipt_time(latest.attempt_at) != started
            or type(latest.rows_written) is not int or latest.rows_written < 0):
        return False
    if len(attempts) == 1:
        return True
    previous = receipt_time(attempts[1].attempt_at)
    return previous is not None and previous < started and attempts[1].invocation_id != latest.invocation_id


def processed_landing_files(committed_offset, log_names, read_log, *, expected_parent=None):
    if type(committed_offset) is not int or not 0 <= committed_offset <= MAX_SPARK_LOG_INDEX:
        raise ValueError("Invalid committed source offset.")
    numeric, compacted = {}, {}
    for name in log_names:
        filename = name.rstrip("/")
        stem = filename.removesuffix(".compact")
        if not stem.isascii() or not stem.isdecimal():
            continue
        if filename != name:
            raise ValueError("Checkpoint source log identity refers to a directory.")
        target = compacted if name.endswith(".compact") else numeric
        if len(stem) > 19 or (len(stem) > 1 and stem.startswith("0")):
            raise ValueError("Ambiguous checkpoint source log identity.")
        index = int(stem)
        if index > MAX_SPARK_LOG_INDEX or index in target:
            raise ValueError("Ambiguous checkpoint source log identity.")
        target[index] = name
    last_compaction = max((offset for offset in compacted if offset <= committed_offset), default=-1)
    required = []
    if last_compaction >= 0:
        required.append(compacted[last_compaction])
    if len(required) + committed_offset - last_compaction > 10000:
        raise ValueError("Checkpoint inspection exceeds the bounded source-log budget.")
    for offset in range(last_compaction + 1, committed_offset + 1):
        if offset not in numeric:
            raise ValueError("A required committed source log is unavailable.")
        required.append(numeric[offset])
    processed = {}
    receipts = 0
    for log_name in required:
        is_compact = log_name.endswith(".compact")
        log_offset = int(log_name[:-8] if is_compact else log_name)
        for line in checkpoint_lines(read_log(log_name)):
            receipts += 1
            if receipts > MAX_SOURCE_RECEIPTS:
                raise ValueError("Checkpoint inspection exceeds the bounded receipt budget.")
            entry = checkpoint_object(line)
            batch = entry.get("batchId")
            if (type(batch) is not int or not 0 <= batch <= log_offset
                    or (not is_compact and batch != log_offset)):
                raise ValueError("Checkpoint contains an uncommitted or invalid source entry.")
            path = entry.get("path")
            if not isinstance(path, str) or not path:
                raise ValueError("Checkpoint source entry is missing its path.")
            if ("?" in path or "#" in path or any(ord(char) < 32 or ord(char) == 127 for char in path)
                    or not path.removeprefix("dbfs:").startswith("/")
                    or path.removeprefix("dbfs:").startswith("//")
                    or re.search(r"%(?![0-9a-fA-F]{2})", path)):
                raise ValueError("Checkpoint source URI is not an absolute Databricks landing path.")
            parsed = urlsplit(path)
            if (parsed.scheme not in ("", "dbfs") or parsed.netloc
                    or not parsed.path.startswith("/") or parsed.path.startswith("//")):
                raise ValueError("Checkpoint source URI is not an absolute Databricks landing path.")
            normalized = unquote(parsed.path, errors="strict")
            if (not normalized.startswith("/") or normalized.startswith("//")
                    or any(part in ("", ".", "..") for part in normalized[1:].split("/"))
                    or any(ord(char) < 32 or ord(char) == 127 for char in normalized)
                    or "\\" in normalized):
                raise ValueError("Checkpoint receipt refers outside the expected landing directory.")
            if expected_parent is not None:
                expected = PurePosixPath(expected_parent)
                actual = PurePosixPath(normalized)
                if actual.parent != expected or any(part == ".." for part in actual.parts):
                    raise ValueError("Checkpoint receipt refers outside the expected landing directory.")
            filename = PurePosixPath(normalized).name
            if not filename or filename in {".", ".."} or normalized.endswith("/"):
                raise ValueError("Checkpoint entry has no file basename.")
            if filename in processed:
                raise ValueError("Ambiguous landing filename in checkpoint history.")
            processed[filename] = normalized
    return set(processed)


def landing_backlog(landed, processed):
    data_files = {name for name in landed if not name.startswith(("_", "."))}
    return data_files - processed
